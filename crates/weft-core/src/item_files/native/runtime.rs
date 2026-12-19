use super::*;
use crate::task::Owned;
use crate::{
    files::{FileRemote, Manifest, TransferPhase, fixed_file_remote},
    service::Operation,
};
use rust_runtime::CancellationToken;
use std::{
    collections::{BTreeMap, BTreeSet},
    time::Instant,
};
use tokio::sync::{mpsc, oneshot, watch};

const SCAN_INTERVAL: Duration = Duration::from_secs(1);
const CHANGE_COALESCE: Duration = Duration::from_millis(100);
const ACTIVE_CHECK_INTERVAL: Duration = Duration::from_secs(1);
const RETRY_MAX: Duration = Duration::from_secs(30);
type Identity = (ItemSpaceKey, String);

/// One scheduler per Owner, with no strong Owner or self reference in its task.
/// Keep the DB actor alive until close completes so final verified progress can be persisted.
pub(crate) struct ItemFileRuntime {
    stop: CancellationToken,
    done: Owned<Result<(), ConnectError>>,
    failure: watch::Receiver<Option<ConnectError>>,
}

impl ItemFileRuntime {
    pub(crate) fn start(owner: &Owner, files: Arc<ManagedFiles>) -> Self {
        let stop = CancellationToken::new();
        let (failed, failure) = watch::channel(None);
        let worker = Worker {
            access: owner.item_access(),
            tx: owner.tx.clone(),
            stats: owner.stats.clone(),
            files,
            stop: stop.clone(),
            verified: BTreeMap::new(),
            retries: BTreeMap::new(),
        };
        let done = Owned::spawn(
            stop.clone(),
            async move {
                let result = worker.run().await;
                if let Err(error) = &result {
                    failed.send_replace(Some(error.clone()));
                }
                result
            },
            || Err(ConnectError::unavailable("Item file worker failed")),
        );
        Self {
            stop,
            failure,
            done,
        }
    }

    pub(crate) fn begin_close(&self) {
        self.stop.cancel();
    }

    pub(crate) fn failure(&self) -> watch::Receiver<Option<ConnectError>> {
        self.failure.clone()
    }

    /// Dropping a close future does not detach the shutdown barrier from subsequent callers.
    pub(crate) async fn close(&self) -> Result<(), ConnectError> {
        self.begin_close();
        self.done.wait().await
    }
}

impl Drop for ItemFileRuntime {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

struct Retry {
    hash: String,
    size: u64,
    source: Option<String>,
    next: Instant,
    delay: Duration,
}

struct Worker {
    access: ItemAccess,
    // Only the final CAS fact uses raw actor admission, so it can flush after public calls close.
    tx: mpsc::Sender<Operation>,
    stats: Arc<crate::stats::Stats>,
    files: Arc<ManagedFiles>,
    stop: CancellationToken,
    verified: BTreeMap<Identity, (String, u64)>,
    retries: BTreeMap<Identity, Retry>,
}

impl Worker {
    fn closing(&self) -> bool {
        self.stop.is_cancelled()
            || self.access.stop.is_cancelled()
            || self.stats.closed.load(Ordering::Relaxed)
    }

    async fn run(mut self) -> Result<(), ConnectError> {
        let mut changed = self.access.changed.clone();
        loop {
            if self.closing() {
                return Ok(());
            }
            changed.borrow_and_update();
            if let Err(error) = self.sweep().await {
                if self.access.stop.is_cancelled()
                    || (self.closing() && error.code == ErrorCode::FailedPrecondition)
                {
                    return Ok(());
                }
                return Err(error);
            }
            // Changes during the sweep remain observable, including SetFile during an old
            // download. Our own final write can cause one no-op sweep, never a SQL busy loop.
            let retry_at = self.retries.values().map(|retry| retry.next).min();
            let retry = async {
                match retry_at {
                    Some(next) => {
                        crate::sleep(next.saturating_duration_since(Instant::now())).await
                    }
                    None => futures::future::pending::<()>().await,
                }
            };
            tokio::select! { biased;
                _ = self.stop.cancelled() => return Ok(()),
                _ = self.access.stop.cancelled() => return Ok(()),
                result = changed.changed() => {
                    if result.is_err() { return Ok(()); }
                    tokio::select! { biased;
                        _ = self.stop.cancelled() => return Ok(()),
                        _ = self.access.stop.cancelled() => return Ok(()),
                        _ = crate::sleep(CHANGE_COALESCE) => {},
                    }
                },
                _ = retry => {},
            }
        }
    }

    async fn sweep(&mut self) -> Result<(), ConnectError> {
        let spaces = self
            .access
            .submit(false, |store| {
                Box::pin(async move { store.item_selected_spaces().await.map_err(items::error) })
            })
            .await?;
        let mut seen = BTreeSet::new();
        for space in spaces {
            let mut after = String::new();
            loop {
                if self.closing() {
                    return Ok(());
                }
                let key = space.clone();
                let cursor = after.clone();
                let page = self
                    .access
                    .submit(false, move |store| {
                        Box::pin(async move {
                            store
                                .item_local_files(&key, &cursor, items::MAX_ITEM_PAGE)
                                .await
                                .map_err(items::error)
                        })
                    })
                    .await?;
                for row in page.entries.into_iter().filter(|row| row.selected) {
                    if self.closing() {
                        return Ok(());
                    }
                    let request = GetItem {
                        space: space.clone(),
                        item_id: row.item_id,
                    };
                    let (file, state) = match self.access.file_snapshot(request.clone()).await {
                        Ok(value) => value,
                        Err(error)
                            if matches!(
                                error.code,
                                ErrorCode::NotFound | ErrorCode::FailedPrecondition
                            ) =>
                        {
                            continue;
                        }
                        Err(error) => return Err(error),
                    };
                    if !state.selected {
                        continue;
                    }
                    let id = (space.clone(), state.item_id.clone());
                    seen.insert(id.clone());
                    if state.status == LocalFileStatus::Ready
                        && self
                            .verified
                            .get(&id)
                            .is_some_and(|v| v.0 == file.hash && v.1 == file.size)
                    {
                        continue;
                    }
                    self.verified.remove(&id);
                    if self.retries.get(&id).is_some_and(|retry| {
                        retry.hash == file.hash
                            && retry.size == file.size
                            && retry.source == state.source_pairing_id
                            && Instant::now() < retry.next
                    }) {
                        continue;
                    }
                    match self.process(&request, &file, &state).await? {
                        Attempt::Ready => {
                            self.verified
                                .insert(id.clone(), (file.hash.clone(), file.size));
                            self.retries.remove(&id);
                        }
                        Attempt::Changed => {
                            self.retries.remove(&id);
                        }
                        Attempt::Failed => {
                            let delay = self
                                .retries
                                .get(&id)
                                .filter(|retry| {
                                    retry.hash == file.hash
                                        && retry.size == file.size
                                        && retry.source == state.source_pairing_id
                                })
                                .map_or(SCAN_INTERVAL, |retry| (retry.delay * 2).min(RETRY_MAX));
                            self.retries.insert(
                                id,
                                Retry {
                                    hash: file.hash,
                                    size: file.size,
                                    source: state.source_pairing_id,
                                    next: Instant::now() + delay,
                                    delay,
                                },
                            );
                        }
                    }
                }
                if !page.has_more {
                    break;
                }
                if page.through == after {
                    return Err(ConnectError::data_loss(
                        "local file pagination did not advance",
                    ));
                }
                after = page.through;
            }
        }
        self.verified.retain(|id, _| seen.contains(id));
        self.retries.retain(|id, _| seen.contains(id));
        Ok(())
    }

    async fn workspace_has_authorized_hash(
        &self,
        space: &ItemSpaceKey,
        hash: &str,
    ) -> Result<bool, ConnectError> {
        let space = space.clone();
        let hash = hash.to_owned();
        self.access
            .submit(false, move |store| {
                Box::pin(async move {
                    store
                        .item_has_ready_file_hash(&space, &hash)
                        .await
                        .map_err(items::error)
                })
            })
            .await
    }

    async fn process(
        &self,
        request: &GetItem,
        file: &ItemFile,
        state: &LocalFileState,
    ) -> Result<Attempt, ConnectError> {
        // Only reuse an existing CAS blob offline when THIS item was already persisted Ready
        // for this exact (hash, size) (startup revalidation), OR this exact workspace already
        // holds a live authorized Ready File Item for this hash (same-workspace dedup).
        // Never promote an unauthorized hash solely because another workspace populated shared CAS.
        let locally_authorized = (state.status == LocalFileStatus::Ready
            && state.hash == file.hash
            && state.verified_bytes == file.size)
            || self
                .workspace_has_authorized_hash(&request.space, &file.hash)
                .await?;
        if locally_authorized {
            let checked = checked_path(&self.files, file).await;
            if self.closing() {
                return Ok(Attempt::Changed);
            }
            match checked {
                Ok((_, file_use)) => {
                    return Ok(
                        if self
                            .fact(
                                request,
                                file,
                                LocalFileStatus::Ready,
                                file.size,
                                false,
                                Some(file_use),
                            )
                            .await?
                            .is_some()
                        {
                            Attempt::Ready
                        } else {
                            Attempt::Changed
                        },
                    );
                }
                Err(error) if fatal_file_error(&error) => return Err(error),
                Err(_) => {}
            }
        }
        if self.closing() {
            return Ok(Attempt::Changed);
        }
        let mut last_verified = state.verified_bytes;
        if state.status == LocalFileStatus::Ready {
            last_verified = 0;
            self.fact(request, file, LocalFileStatus::Failed, 0, false, None)
                .await?;
        }
        if !self
            .wanted(request, file, state.source_pairing_id.as_deref())
            .await?
        {
            self.fact(
                request,
                file,
                LocalFileStatus::Failed,
                last_verified,
                true,
                None,
            )
            .await?;
            return Ok(Attempt::Failed);
        }
        let remote = match self
            .remote(request, file, state.source_pairing_id.as_deref())
            .await
        {
            Ok(remote) => remote,
            Err(_) => {
                self.fact(
                    request,
                    file,
                    LocalFileStatus::Failed,
                    last_verified,
                    true,
                    None,
                )
                .await?;
                return Ok(Attempt::Failed);
            }
        };
        // Retain one outer use through transfer join, final verification and the SQL fact.
        // The ManagedTransfer has its own admission guard; neither guard is cloned/unlocked.
        // Always verify remote manifest authorization even if the hash already exists in shared
        // CAS (for example imported by another workspace).
        let admission = async {
            let file_use = self.files.acquire_use().await?;
            let transfer = self
                .files
                .download_requiring_remote_auth(remote, &file.hash)
                .await?;
            Ok::<_, ManagedFileError>((transfer, file_use))
        }
        .await;
        let (transfer, file_use) = match admission {
            Ok(transfer) => transfer,
            Err(error) => {
                let error = file_error(error);
                if fatal_file_error(&error) {
                    return Err(error);
                }
                self.fact(
                    request,
                    file,
                    LocalFileStatus::Failed,
                    last_verified,
                    true,
                    None,
                )
                .await?;
                return Ok(Attempt::Failed);
            }
        };
        let cancel = transfer.cancellation_token();
        let mut states = transfer.states();
        let wait = transfer.wait();
        tokio::pin!(wait);
        let mut changed = self.access.changed.clone();
        let mut tick = tokio::time::interval(ACTIVE_CHECK_INTERVAL);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut cancelling = false;
        let mut observing = true;
        // A failed SQL update must still cancel and join the owned transfer.
        let mut storage_error = self
            .fact(
                request,
                file,
                LocalFileStatus::Downloading,
                last_verified,
                true,
                None,
            )
            .await
            .err();
        if storage_error.is_some() {
            cancel.cancel();
            cancelling = true;
        }
        let result = loop {
            tokio::select! { biased;
                _ = self.stop.cancelled(), if !cancelling => { cancel.cancel(); cancelling = true; },
                _ = self.access.stop.cancelled(), if !cancelling => { cancel.cancel(); cancelling = true; },
                result = &mut wait => break result,
                value = states.changed(), if observing && !cancelling => {
                    observing = value.is_ok();
                    let state = states.borrow_and_update().clone();
                    if state.total_bytes == file.size && state.phase != TransferPhase::Pending && state.verified_bytes != last_verified {
                        last_verified = state.verified_bytes;
                        if let Err(error) = self.fact(request, file, LocalFileStatus::Downloading, last_verified, true, None).await {
                            storage_error = Some(error); cancel.cancel(); cancelling = true;
                        }
                    }
                },
                _ = changed.changed(), if !cancelling => {
                    match self.wanted(request, file, state.source_pairing_id.as_deref()).await {
                        Ok(true) if !self.closing() => {},
                        Ok(_) => { cancel.cancel(); cancelling = true; },
                        Err(error) => { storage_error = Some(error); cancel.cancel(); cancelling = true; },
                    }
                },
                _ = tick.tick(), if !cancelling => {
                    match self.wanted(request, file, state.source_pairing_id.as_deref()).await {
                        Ok(true) if !self.closing() => {},
                        Ok(_) => { cancel.cancel(); cancelling = true; },
                        Err(error) => { storage_error = Some(error); cancel.cancel(); cancelling = true; },
                    }
                },
            }
        };
        let final_state = states.borrow().clone();
        // Pending cancellation has no new verification, so it cannot erase a persisted prefix.
        if final_state.total_bytes == file.size && final_state.phase != TransferPhase::Pending {
            last_verified = final_state.verified_bytes;
        }
        let mut ready = false;
        let mut file_failure = None;
        match result {
            Ok(_) if !cancelling && !self.closing() => {
                match checked_path(&self.files, file).await {
                    Ok(_) => ready = !self.closing(),
                    Err(error) if fatal_file_error(&error) => file_failure = Some(error),
                    Err(_) => {}
                }
            }
            Err(error) => {
                let error = file_error(error);
                if fatal_file_error(&error) {
                    file_failure = Some(error);
                }
            }
            _ => {}
        }
        let status = if ready {
            LocalFileStatus::Ready
        } else if last_verified == 0 && cancelling {
            LocalFileStatus::Missing
        } else {
            LocalFileStatus::Failed
        };
        let published = self
            .fact(
                request,
                file,
                status,
                if ready { file.size } else { last_verified },
                !ready,
                Some(file_use),
            )
            .await;
        if let Some(error) = file_failure {
            // Expected close rejects new CAS work; an actual worker failure remains fatal even
            // when shutdown races it. ManagedFiles also retains its typed failure for Owner.close.
            if error.code != ErrorCode::FailedPrecondition || !self.closing() {
                return Err(error);
            }
        }
        if self.closing() {
            // The DB actor may already be gone on implicit Owner drop. Explicit close keeps it
            // alive and therefore must retain a genuine persistence failure in the close result.
            if !self.access.stop.is_cancelled() {
                published?;
            }
            return Ok(Attempt::Changed);
        }
        if let Some(error) = storage_error {
            return Err(error);
        }
        if published?.is_none() || cancelling {
            return Ok(Attempt::Changed);
        }
        Ok(if ready {
            Attempt::Ready
        } else {
            Attempt::Failed
        })
    }

    async fn wanted(
        &self,
        request: &GetItem,
        file: &ItemFile,
        source: Option<&str>,
    ) -> Result<bool, ConnectError> {
        if self.closing() {
            return Ok(false);
        }
        let request = request.clone();
        let file = file.clone();
        let source = source.map(str::to_owned);
        self.access
            .submit(false, move |store| {
                Box::pin(async move {
                    let (current, state) = match snapshot(store, &request).await {
                        Ok(value) => value,
                        Err(error)
                            if matches!(
                                error.code,
                                ErrorCode::NotFound | ErrorCode::FailedPrecondition
                            ) =>
                        {
                            return Ok(false);
                        }
                        Err(error) => return Err(error),
                    };
                    if !state.selected
                        || state.source_pairing_id != source
                        || current.hash != file.hash
                        || current.size != file.size
                    {
                        return Ok(false);
                    }
                    let Some(source) = source else {
                        return Ok(false);
                    };
                    match pairing(store, &request.space, &source).await {
                        Ok(_) => Ok(true),
                        Err(error)
                            if matches!(
                                error.code,
                                ErrorCode::NotFound | ErrorCode::FailedPrecondition
                            ) =>
                        {
                            Ok(false)
                        }
                        Err(error) => Err(error),
                    }
                })
            })
            .await
    }

    async fn remote(
        &self,
        request: &GetItem,
        file: &ItemFile,
        source: Option<&str>,
    ) -> Result<Arc<dyn FileRemote>, ConnectError> {
        let key = request.space.clone();
        let id = source
            .ok_or_else(|| {
                ConnectError::failed_precondition("selected file has no source pairing")
            })?
            .to_owned();
        let record = self
            .access
            .submit(false, move |store| {
                Box::pin(async move { pairing(store, &key, &id).await })
            })
            .await?;
        let client = crate::pairing::client(&record)?;
        fixed_file_remote(
            client,
            Manifest {
                hash: file.hash.clone(),
                size: file.size,
            },
        )
        .map_err(|error| file_error(error.into()))
    }

    async fn fact(
        &self,
        request: &GetItem,
        file: &ItemFile,
        status: LocalFileStatus,
        verified_bytes: u64,
        preserve_ready: bool,
        file_use: Option<FileUse>,
    ) -> Result<Option<LocalFileState>, ConnectError> {
        let request = request.clone();
        let expected = file.clone();
        let stop = self.stop.clone();
        let lifetime = self.access.stop.clone();
        let stats = self.stats.clone();
        let (reply, receive) = oneshot::channel();
        self.tx
            .send(Operation::Storage(Box::new(move |store| {
                Box::pin(async move {
                    // Keep the actual guard in the operation, not in its reply observer.
                    let _file_use = file_use;
                    if reply.is_closed() {
                        return false;
                    }
                    let status = if status == LocalFileStatus::Ready
                        && (stop.is_cancelled()
                            || lifetime.is_cancelled()
                            || stats.closed.load(Ordering::Relaxed))
                    {
                        LocalFileStatus::Failed
                    } else {
                        status
                    };
                    let result = record_fact(
                        store,
                        &request,
                        &expected,
                        status,
                        verified_bytes,
                        preserve_ready,
                    )
                    .await;
                    let changed = result.as_ref().is_ok_and(|(_, changed)| *changed);
                    let _ = reply.send(result.map(|(value, _)| value));
                    changed
                })
            })))
            .await
            .map_err(|_| ConnectError::unavailable("Item file actor unavailable"))?;
        receive
            .await
            .map_err(|_| ConnectError::unavailable("Item file actor unavailable"))?
    }
}

enum Attempt {
    Ready,
    Changed,
    Failed,
}

#[cfg(test)]
mod publication_use_tests;
