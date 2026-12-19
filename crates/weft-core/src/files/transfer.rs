use super::{
    CHECKPOINT_BYTES, CHUNK_SIZE, DOWNLOAD_CONCURRENCY, FileError, FileRemote, FileResult,
    FileStore, FileUse, check_cancelled,
    disk::verify_file,
    layout::sync_parent,
    manifest::{ManifestFile, write_header},
    validate_hash,
};
use futures::{StreamExt, future::BoxFuture, stream::FuturesUnordered};
use rust_runtime::{CancellationToken, TaskHandle};
use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::{self, Read, Seek, SeekFrom, Write},
    path::PathBuf,
    sync::Arc,
};
use tokio::sync::watch;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransferPhase {
    Pending,
    Downloading,
    Verifying,
    Ready,
    Cancelled,
    Failed,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TransferState {
    pub hash: String,
    pub total_bytes: u64,
    pub verified_bytes: u64,
    pub phase: TransferPhase,
    pub error: Option<String>,
}

pub struct Transfer {
    states: watch::Receiver<TransferState>,
    stop: CancellationToken,
    task: Option<TaskHandle<FileResult<PathBuf>>>,
}

impl Transfer {
    /// Admit from a native blocking caller: shared use is acquired before Pending or spawn.
    /// Async callers use ManagedFiles::download, which acquires on its existing worker.
    pub fn download(store: FileStore, remote: Arc<dyn FileRemote>, hash: &str) -> FileResult<Self> {
        validate_hash(hash)?;
        let file_use = store.acquire_use()?;
        Self::download_with_use(store, remote, hash, file_use, false, false)
    }

    /// The caller must supply the guard obtained from this same store. Only ManagedFiles
    /// and the blocking entry above perform this handoff; no caller-supplied cross-store permit.
    pub(crate) fn download_with_use(
        store: FileStore,
        remote: Arc<dyn FileRemote>,
        hash: &str,
        file_use: FileUse,
        queue_same_object: bool,
        verify_remote_before_local_hit: bool,
    ) -> FileResult<Self> {
        validate_hash(hash)?;
        let initial = TransferState {
            hash: hash.to_owned(),
            total_bytes: 0,
            verified_bytes: 0,
            phase: TransferPhase::Pending,
            error: None,
        };
        let (sender, states) = watch::channel(initial);
        let stop = CancellationToken::new();
        let cancelled = stop.clone();
        let hash = hash.to_owned();
        let task = crate::spawn(async move {
            // All disk work belongs to one blocking worker. Network futures use the native
            // runtime and remain cancellable; dropping the observer never detaches this join.
            let runtime = tokio::runtime::Handle::current();
            let progress = sender.clone();
            let result = tokio::task::spawn_blocking(move || {
                // Own the admission guard through all I/O, cancellation and checkpoint cleanup.
                let _file_use = file_use;
                use crate::diagnostics::{Observation, Operation, Outcome};
                let observation = Observation::begin(Operation::FileTransfer);
                let result = runtime.block_on(download(
                    store,
                    remote,
                    &hash,
                    &cancelled,
                    &progress,
                    queue_same_object,
                    verify_remote_before_local_hit,
                ));
                observation.finish(match &result {
                    Ok(_) => Outcome::Succeeded,
                    Err(FileError::Cancelled) => Outcome::Interrupted,
                    Err(_) => Outcome::Failed,
                });
                result
            })
            .await
            .map_err(FileError::from)
            .and_then(|result| result);
            if let Err(error) = &result {
                sender.send_modify(|state| {
                    state.phase = if matches!(error, FileError::Cancelled) {
                        TransferPhase::Cancelled
                    } else {
                        TransferPhase::Failed
                    };
                    state.error = Some(error.to_string());
                });
            }
            result
        });
        Ok(Self {
            states,
            stop,
            task: Some(task),
        })
    }

    pub fn states(&self) -> watch::Receiver<TransferState> {
        self.states.clone()
    }

    pub fn cancel(&self) {
        self.stop.cancel();
    }

    /// Save this token before wait(self) consumes the handle when another task controls cancellation.
    pub fn cancellation_token(&self) -> CancellationToken {
        self.stop.clone()
    }

    /// Join cancellation/error cleanup, including the final durable verified-prefix checkpoint.
    pub async fn wait(mut self) -> FileResult<PathBuf> {
        let task = self
            .task
            .take()
            .ok_or(FileError::Invalid("transfer already awaited"))?;
        task.wait().await?
    }
}

impl Drop for Transfer {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

async fn download(
    store: FileStore,
    remote: Arc<dyn FileRemote>,
    hash: &str,
    stop: &CancellationToken,
    states: &watch::Sender<TransferState>,
    queue_same_object: bool,
    verify_remote_before_local_hit: bool,
) -> FileResult<PathBuf> {
    check_cancelled(stop)?;
    // The original blocking closure owns the admission guard through this entire future.
    let _writer = store.object_writer(hash, queue_same_object.then_some(stop))?;
    // Published content can recover offline, but only after checking every chunk and the root.
    // When `verify_remote_before_local_hit` is set (workspace-scoped sync over shared CAS),
    // prove the remote peer authorizes `(hash, size)` before reusing a pre-existing CAS object.
    if store.object_path(hash)?.try_exists()? {
        let summary = store.manifest(hash)?;
        if verify_remote_before_local_hit {
            let remote_manifest = remote.manifest(hash).await?;
            remote_manifest.validate()?;
            if remote_manifest != summary {
                return Err(FileError::Integrity(
                    "remote manifest differs from local object",
                ));
            }
        }
        states.send_modify(|state| {
            state.total_bytes = summary.size;
            state.phase = TransferPhase::Verifying;
        });
        let path = store.ready_path_cancellable(hash, stop)?;
        states.send_modify(|state| {
            state.verified_bytes = summary.size;
            state.phase = TransferPhase::Ready;
        });
        return Ok(path);
    }

    let mut manifest = fetch_manifest(&store, &*remote, hash, stop, states).await?;
    check_cancelled(stop)?;
    let partial_path = store.partial_path(hash)?;
    store.prepare_parent(&partial_path)?;
    let mut partial = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&partial_path)?;
    let mut prefix = recover_partial(&store, &mut partial, &mut manifest, stop, states)?;
    states.send_modify(|state| state.phase = TransferPhase::Downloading);

    let received = receive_chunks(
        &store,
        remote,
        &mut partial,
        &mut manifest,
        &mut prefix,
        stop,
        states,
    )
    .await;
    // receive_chunks has dropped ALL in-flight requests and bounded reorder buffers here.
    // A failed write may have left a short tail: remove it before syncing verified bytes.
    checkpoint(&store, &mut partial, prefix, states)?;
    received?;
    check_cancelled(stop)?;
    states.send_modify(|state| state.phase = TransferPhase::Verifying);
    verify_file(&mut partial, &mut manifest, stop)?;
    check_cancelled(stop)?;
    let progress_manifest = store.progress_manifest_path(hash)?;
    // A resumed transfer must retain its table if object publication fails.
    // Only the compact hash table needs a separate staging name on Android and HarmonyOS.
    #[cfg(any(target_os = "android", target_env = "ohos"))]
    let table = {
        let mut staged = store.staging("manifest")?;
        io::copy(&mut File::open(&progress_manifest)?, &mut staged.file)?;
        staged
    };
    #[cfg(any(target_os = "android", target_env = "ohos"))]
    let candidate = &table.path;
    #[cfg(not(any(target_os = "android", target_env = "ohos")))]
    let candidate = &progress_manifest;
    store.publish_manifest(candidate, &manifest.summary, stop)?;
    let destination = store.publish_object(&partial_path, &manifest.summary, stop)?;
    // Only our resumable state is removed, after the final object name is durable. A failure
    // before this point retains the verified prefix for a fresh scan on the next attempt.
    drop(partial);
    drop(manifest);
    match fs::remove_file(&partial_path) {
        Ok(()) => {}
        // A successful exclusive rename has already consumed the partial.
        #[cfg(any(target_os = "android", target_env = "ohos"))]
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    fs::remove_file(&progress_manifest)?;
    sync_parent(&partial_path)?;
    states.send_modify(|state| state.phase = TransferPhase::Ready);
    Ok(destination)
}

async fn fetch_manifest(
    store: &FileStore,
    remote: &dyn FileRemote,
    hash: &str,
    stop: &CancellationToken,
    states: &watch::Sender<TransferState>,
) -> FileResult<ManifestFile> {
    let summary = tokio::select! { biased;
        _ = stop.cancelled() => return Err(FileError::Cancelled),
        value = remote.manifest(hash) => value?,
    };
    summary.validate()?;
    if summary.hash != hash {
        return Err(FileError::Integrity(
            "manifest does not match requested hash",
        ));
    }
    states.send_modify(|state| state.total_bytes = summary.size);
    let mut staged = store.staging("manifest")?;
    write_header(&mut staged.file, &summary)?;
    let mut start = 0;
    while start < summary.chunk_count() {
        let page = tokio::select! { biased;
            _ = stop.cancelled() => return Err(FileError::Cancelled),
            value = remote.manifest_page(hash, start) => value?,
        };
        page.validate(&summary, start)?;
        check_cancelled(stop)?;
        for hash in &page.chunk_hashes {
            staged.file.write_all(hash)?;
        }
        start = start
            .checked_add(page.chunk_hashes.len() as u64)
            .ok_or(FileError::Invalid("manifest page offset overflow"))?;
    }
    // Do not open or modify a partial blob until the entire new table is validated and durable.
    staged.file.sync_all()?;
    let destination = store.progress_manifest_path(hash)?;
    store.prepare_parent(&destination)?;
    check_cancelled(stop)?;
    // This is node-local, untrusted recovery state, not a published manifest. A new attempt
    // replaces it only after fetching a complete table, then rehashes ALL retained bytes.
    fs::rename(&staged.path, &destination)?;
    sync_parent(&destination)?;
    ManifestFile::open(&destination, hash)
}

fn recover_partial(
    store: &FileStore,
    partial: &mut File,
    manifest: &mut ManifestFile,
    stop: &CancellationToken,
    states: &watch::Sender<TransferState>,
) -> FileResult<u64> {
    // Every attempt starts at zero, including a retry after an interrupted recovery scan.
    partial.seek(SeekFrom::Start(0))?;
    let mut prefix = 0;
    let recovered = recover_prefix(partial, manifest, stop, &mut prefix);
    if recovered.is_ok() {
        // A completed scan identified the verified prefix and any corrupt/short/excess tail.
        checkpoint(store, partial, prefix, states)?;
    } else {
        // Cancellation/read failure says nothing about the unexamined suffix. Preserve these
        // previously retained bytes; sync and report only what this attempt actually verified.
        sync_progress(store, partial, prefix, states)?;
    }
    recovered?;
    Ok(prefix)
}

fn recover_prefix(
    partial: &mut File,
    manifest: &mut ManifestFile,
    stop: &CancellationToken,
    prefix: &mut u64,
) -> FileResult<()> {
    let mut buffer = vec![0; CHUNK_SIZE];
    for index in 0..manifest.summary.chunk_count() {
        check_cancelled(stop)?;
        let length = manifest.summary.chunk_len(index)?;
        match partial.read_exact(&mut buffer[..length]) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => break,
            Err(error) => return Err(error.into()),
        }
        match manifest.verify_chunk(index, &buffer[..length]) {
            Ok(()) => {}
            Err(FileError::Integrity(_)) => break,
            Err(error) => return Err(error),
        }
        *prefix = prefix
            .checked_add(length as u64)
            .ok_or(FileError::Invalid("verified prefix overflow"))?;
    }
    check_cancelled(stop)?;
    Ok(())
}

/// The total number of queued requests AND completed out-of-order chunks never exceeds eight.
/// FuturesUnordered observes an error immediately, even if an earlier response is still pending.
async fn receive_chunks(
    store: &FileStore,
    remote: Arc<dyn FileRemote>,
    partial: &mut File,
    manifest: &mut ManifestFile,
    prefix: &mut u64,
    stop: &CancellationToken,
    states: &watch::Sender<TransferState>,
) -> FileResult<()> {
    let mut pending = FuturesUnordered::new();
    let mut ready = BTreeMap::new();
    let mut next = prefix.div_ceil(CHUNK_SIZE as u64);
    let mut requested = next;
    let mut last_checkpoint = *prefix;
    let mut first_written = true;
    let count = manifest.summary.chunk_count();
    while next < count {
        check_cancelled(stop)?;
        while requested < count && pending.len() + ready.len() < DOWNLOAD_CONCURRENCY {
            pending.push(request_chunk(
                remote.clone(),
                manifest.summary.hash.clone(),
                requested,
            ));
            requested = requested
                .checked_add(1)
                .ok_or(FileError::Invalid("chunk index overflow"))?;
        }
        let (index, bytes) = tokio::select! { biased;
            _ = stop.cancelled() => return Err(FileError::Cancelled),
            value = pending.next() => value
                .ok_or(FileError::Invalid("download window is empty"))??,
        };
        manifest.verify_chunk(index, &bytes)?;
        ready.insert(index, bytes);
        while let Some(bytes) = ready.remove(&next) {
            check_cancelled(stop)?;
            partial.write_all(&bytes)?;
            *prefix = prefix
                .checked_add(bytes.len() as u64)
                .ok_or(FileError::Invalid("verified prefix overflow"))?;
            next = next
                .checked_add(1)
                .ok_or(FileError::Invalid("chunk index overflow"))?;
            if first_written || *prefix - last_checkpoint >= CHECKPOINT_BYTES {
                checkpoint(store, partial, *prefix, states)?;
                last_checkpoint = *prefix;
                first_written = false;
            }
        }
    }
    Ok(())
}

fn request_chunk(
    remote: Arc<dyn FileRemote>,
    hash: String,
    index: u64,
) -> BoxFuture<'static, FileResult<(u64, Vec<u8>)>> {
    Box::pin(async move { Ok((index, remote.chunk(&hash, index).await?)) })
}

fn checkpoint(
    store: &FileStore,
    partial: &mut File,
    prefix: u64,
    states: &watch::Sender<TransferState>,
) -> FileResult<()> {
    partial.set_len(prefix)?;
    partial.seek(SeekFrom::Start(prefix))?;
    sync_progress(store, partial, prefix, states)
}

fn sync_progress(
    store: &FileStore,
    partial: &File,
    prefix: u64,
    states: &watch::Sender<TransferState>,
) -> FileResult<()> {
    partial.sync_all()?;
    let hash = states.borrow().hash.clone();
    sync_parent(&store.partial_path(&hash)?)?;
    states.send_modify(|state| state.verified_bytes = prefix);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::files::manifest::HEADER_SIZE;

    struct RecoveryFixture {
        _directory: tempfile::TempDir,
        store: FileStore,
        manifest: ManifestFile,
        partial: File,
        bytes: Vec<u8>,
        states: watch::Sender<TransferState>,
        observed: watch::Receiver<TransferState>,
    }

    impl RecoveryFixture {
        fn new() -> Self {
            let directory = tempfile::tempdir().unwrap();
            let source = directory.path().join("source");
            let bytes = (0..CHUNK_SIZE * 3 + 137)
                .map(|index| (index % 251) as u8)
                .collect::<Vec<_>>();
            fs::write(&source, &bytes).unwrap();
            let store = FileStore::open(directory.path().join("cas")).unwrap();
            let summary = store.import_file(source).unwrap();
            let partial_path = store.partial_path(&summary.hash).unwrap();
            store.prepare_parent(&partial_path).unwrap();
            fs::rename(store.object_path(&summary.hash).unwrap(), &partial_path).unwrap();
            let progress_manifest = store.progress_manifest_path(&summary.hash).unwrap();
            fs::rename(
                store.manifest_path(&summary.hash).unwrap(),
                &progress_manifest,
            )
            .unwrap();
            let partial = OpenOptions::new()
                .read(true)
                .write(true)
                .open(&partial_path)
                .unwrap();
            partial.sync_all().unwrap();
            sync_parent(&partial_path).unwrap();
            let manifest = ManifestFile::open(&progress_manifest, &summary.hash).unwrap();
            let (states, observed) = watch::channel(TransferState {
                hash: summary.hash,
                total_bytes: summary.size,
                verified_bytes: 0,
                phase: TransferPhase::Pending,
                error: None,
            });
            Self {
                _directory: directory,
                store,
                manifest,
                partial,
                bytes,
                states,
                observed,
            }
        }

        fn recover(&mut self, stop: &CancellationToken) -> FileResult<u64> {
            recover_partial(
                &self.store,
                &mut self.partial,
                &mut self.manifest,
                stop,
                &self.states,
            )
        }

        fn assert_retained(&self, verified: u64) {
            let path = self
                .store
                .partial_path(&self.manifest.summary.hash)
                .unwrap();
            assert_eq!(
                self.partial.metadata().unwrap().len(),
                self.bytes.len() as u64
            );
            assert_eq!(fs::read(path).unwrap(), self.bytes);
            assert_eq!(self.observed.borrow().verified_bytes, verified);
            assert_ne!(self.observed.borrow().phase, TransferPhase::Ready);
            assert!(
                !self
                    .store
                    .object_path(&self.manifest.summary.hash)
                    .unwrap()
                    .exists()
            );
        }
    }

    #[test]
    fn cancelled_recovery_preserves_durable_suffix_and_retry_rechecks_from_zero() {
        let mut fixture = RecoveryFixture::new();
        let stop = CancellationToken::new();
        // Deterministically model cancellation between opening an existing part and scanning it.
        stop.cancel();
        assert!(matches!(fixture.recover(&stop), Err(FileError::Cancelled)));
        fixture.assert_retained(0);

        // No unexamined bytes are trusted by the next attempt. Leave the cursor past the corrupt
        // block so this also proves the recovery helper explicitly restarts its scan at zero.
        let offset = CHUNK_SIZE as u64 + 11;
        fixture.partial.seek(SeekFrom::Start(offset)).unwrap();
        fixture
            .partial
            .write_all(&[fixture.bytes[offset as usize] ^ 1])
            .unwrap();
        fixture.partial.seek(SeekFrom::End(0)).unwrap();
        assert_eq!(
            fixture.recover(&CancellationToken::new()).unwrap(),
            CHUNK_SIZE as u64
        );
        assert_eq!(fixture.partial.metadata().unwrap().len(), CHUNK_SIZE as u64);
        assert_eq!(fixture.observed.borrow().verified_bytes, CHUNK_SIZE as u64);
        assert_ne!(fixture.observed.borrow().phase, TransferPhase::Ready);
    }

    #[test]
    fn recovery_read_failure_preserves_unexamined_suffix_and_reports_only_verified_prefix() {
        let mut fixture = RecoveryFixture::new();
        // The table handle passed fixed-header checks already. Removing hashes after the first
        // entry injects a deterministic read error only after one complete block was verified.
        let table = fixture
            .store
            .progress_manifest_path(&fixture.manifest.summary.hash)
            .unwrap();
        OpenOptions::new()
            .write(true)
            .open(table)
            .unwrap()
            .set_len(HEADER_SIZE + 32)
            .unwrap();
        assert!(matches!(
            fixture.recover(&CancellationToken::new()),
            Err(FileError::Io(_))
        ));
        fixture.assert_retained(CHUNK_SIZE as u64);
    }
}
