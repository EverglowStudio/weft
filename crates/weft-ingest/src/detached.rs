//! File-level detached read seam for transferring provider bytes outside the
//! host process while preserving `weft-ingest`'s full discovery, exclusion,
//! publication, checkpoint, and fencing semantics.

use crate::{JobKey, Result};
use futures::future::BoxFuture;
use std::{fmt, path::PathBuf, sync::Arc};
use weft_plugin_host::Attempt;
use weft_plugin_sdk::{CancellationToken, Target};

/// Callback invoked by a [`DetachedFileReader`] as verified bytes land on disk,
/// advancing live progress snapshots and durable `staged_bytes` checkpoints.
pub type DetachedProgressSink = Arc<dyn Fn(u64) + Send + Sync>;

/// Complete, authorized specification for one file read delegated to a
/// [`DetachedFileReader`].
#[derive(Clone)]
pub struct DetachedReadRequest {
    pub job_key: JobKey,
    pub target_key: String,
    pub stage_name: String,
    pub stage_dir: PathBuf,
    pub attempt: Attempt,
    pub claim_worker_id: String,
    pub claim_token: String,
    pub plugin_id: String,
    pub artifact: String,
    pub target: Target,
    pub read_start: u64,
    pub expected_size: Option<u64>,
    pub max_file_bytes: u64,
    pub context: Vec<u8>,
}

impl fmt::Debug for DetachedReadRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DetachedReadRequest")
            .field("job_key", &self.job_key)
            .field("target_key", &self.target_key)
            .field("stage_name", &self.stage_name)
            .field("stage_dir", &self.stage_dir)
            .field("invocation", &self.attempt.invocation())
            .field("claim_worker_id", &self.claim_worker_id)
            .field("has_claim_token", &(!self.claim_token.is_empty()))
            .field("plugin_id", &self.plugin_id)
            .field("artifact", &self.artifact)
            .field("target_id", &self.target.id)
            .field("read_start", &self.read_start)
            .field("expected_size", &self.expected_size)
            .field("max_file_bytes", &self.max_file_bytes)
            .field("context_len", &self.context.len())
            .finish()
    }
}

/// Verified completion receipt returned by [`DetachedFileReader::read_file`]
/// before CAS sealing and database publication.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DetachedReadResult {
    pub transfer_id: String,
    pub stage_path: PathBuf,
    pub size: u64,
    pub sha256: String,
}

/// Host-installed detached file transfer seam invoked from `pipeline::prepare_file`.
///
/// Discovery, target exclusion, Ready dedup reuse, publication, and checkpoint
/// promotion remain exclusively inside `weft-ingest`.
pub trait DetachedFileReader: Send + Sync {
    /// Start or attach to a detached file read for `req`.
    ///
    /// - `handoff_stop` requests a clean host detach without cancelling the
    ///   underlying transfer process (returning `Err(Error::HandedOff)`).
    /// - `cancel_stop` requests permanent cancellation/abortion of the transfer.
    fn read_file(
        &self,
        req: DetachedReadRequest,
        on_bytes: DetachedProgressSink,
        handoff_stop: CancellationToken,
        cancel_stop: CancellationToken,
    ) -> BoxFuture<'_, Result<DetachedReadResult>>;

    /// Acknowledge that `transfer_id` has been durably published in storage so
    /// the detached worker and its capacity slot may exit cleanly.
    fn ack_published(&self, transfer_id: &str) -> BoxFuture<'_, Result<()>>;

    /// Permanently abort `transfer_id` after job withdrawal, exclusion, or
    /// unrecoverable validation failure.
    ///
    /// Must return `Ok(())` only once the detached transfer worker has settled
    /// and can no longer write to the stage file; returning `Err(_)` prevents
    /// scratch deletion and untrusted-block truncation.
    fn abort_transfer(&self, transfer_id: &str) -> BoxFuture<'_, Result<()>>;

    /// Return `true` when at least one detached transfer belonging to `job_key`
    /// is still alive (or awaiting publication acknowledgment) so handoff leaves
    /// the durable job claim `Running` instead of pausing it.
    fn has_live_transfer(&self, job_key: &JobKey) -> BoxFuture<'_, bool>;

    /// Return the active or unacknowledged `transfer_id` for `(job_key, target_key)`
    /// if one exists, enabling adopted re-attachment, retry acknowledgment after a
    /// transient publication failure, and targeted abort on exclusion/withdrawal.
    fn active_transfer_id(
        &self,
        job_key: &JobKey,
        target_key: &str,
    ) -> BoxFuture<'_, Option<String>>;

    /// Return `true` when `job_key` may safely detach across a rolling host
    /// handoff (preserving its `Running` claim for replacement adoption).
    /// Returning `false` pauses the job cleanly instead of handing it off.
    fn can_detach_for_handoff(&self, _job_key: &JobKey) -> BoxFuture<'_, bool> {
        Box::pin(async { true })
    }
}
