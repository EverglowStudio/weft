use serde::{Deserialize, Serialize};
use std::sync::Arc;
pub use weft_plugin_sdk::{SkipCounts, SkipReason, SkipUnit};
use weft_storage::items::{ItemBatchReceipt, ItemContentKind, ItemError, ItemFile, ItemSpaceKey};

/// Structural limit for charged full/compacting jobs, independent of a handle's budget.
pub const MAX_JOBS: u32 = 8192;
/// Default admission budget for retained full jobs, including completed jobs.
pub const DEFAULT_JOB_BUDGET: u32 = 4096;
/// Global evidence budget for explicitly settled, immutable unsuccessful jobs.
/// Each original job, target and extra placement consumes one row.
pub const MAX_ARCHIVE_ROWS: u32 = 8192;
pub const MAX_TARGETS: u64 = 1_000_000;
pub const MAX_PAGE: u32 = 128;
pub const MAX_CONTROL_BYTES: usize = 1024 * 1024;
pub const MIN_LEASE_MS: u32 = 100;
pub const MAX_LEASE_MS: u32 = 60_000;

/// Admission budget for full and compacting work across the database. Completed
/// commands release capacity on compaction. A projection owner may also settle an
/// unsuccessful command into the separate, row-bounded historical archive.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct JobBudget(u32);

impl JobBudget {
    pub fn new(max_jobs: u32) -> JobResult<Self> {
        if !(1..=MAX_JOBS).contains(&max_jobs) {
            return Err(JobError::Invalid("invalid job budget"));
        }
        Ok(Self(max_jobs))
    }

    pub fn max_jobs(self) -> u32 {
        self.0
    }
}

impl Default for JobBudget {
    fn default() -> Self {
        Self(DEFAULT_JOB_BUDGET)
    }
}

/// Snapshot of the durable job admission and unsuccessful-archive quota usage.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobQuotaUsage {
    pub accepted: usize,
    pub max_jobs: usize,
    pub archived_rows: usize,
    pub max_archive_rows: usize,
}

/// Persisted detail-retention state stored on `weft_ingest_job.details`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobDetailsState {
    Full,
    FullRetained,
    ArchivedUnsuccessful,
    SettledFull,
    Compacting,
    Compacted,
    CompactingSettledFull,
    CompactingArchived,
    CompactedUnsuccessful,
}

impl JobDetailsState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Full => "full",
            Self::FullRetained => super::compact::RETAINED,
            Self::ArchivedUnsuccessful => super::compact::ARCHIVED,
            Self::SettledFull => super::compact::SETTLED_FULL,
            Self::Compacting => "compacting",
            Self::Compacted => "compacted",
            Self::CompactingSettledFull => super::compact::COMPACTING_SETTLED_FULL,
            Self::CompactingArchived => super::compact::COMPACTING_ARCHIVED,
            Self::CompactedUnsuccessful => super::compact::COMPACTED_UNSUCCESSFUL,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct JobKey {
    pub namespace: String,
    pub command_id: String,
}

/// Provider-defined public bounds for the root listing. Page cursors are separate.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum IncrementalDiscovery {
    Initial,
    Checkpoint(Vec<u8>),
    /// Exclusive lower bound and inclusive upper bound.
    Backfill {
        after: Vec<u8>,
        through: Vec<u8>,
    },
}

impl IncrementalDiscovery {
    fn validate(&self) -> JobResult<()> {
        let valid = |value: &[u8]| !value.is_empty() && value.len() <= MAX_CONTROL_BYTES;
        match self {
            Self::Initial => Ok(()),
            Self::Checkpoint(value) if valid(value) => Ok(()),
            Self::Backfill { after, through }
                if valid(after)
                    && valid(through)
                    && after.len() + through.len() <= MAX_CONTROL_BYTES =>
            {
                Ok(())
            }
            _ => Err(JobError::Invalid("invalid incremental discovery bounds")),
        }
    }
}

impl From<&IncrementalDiscovery> for weft_plugin_sdk::IncrementalDiscovery {
    fn from(value: &IncrementalDiscovery) -> Self {
        use weft_plugin_sdk::{DiscoveryRange, incremental_discovery::Start};
        let start = match value {
            IncrementalDiscovery::Initial => None,
            IncrementalDiscovery::Checkpoint(bytes) => Some(Start::Checkpoint(bytes.clone())),
            IncrementalDiscovery::Backfill { after, through } => {
                Some(Start::Backfill(Box::new(DiscoveryRange {
                    after: after.clone(),
                    through: through.clone(),
                    ..Default::default()
                })))
            }
        };
        Self {
            start,
            ..Default::default()
        }
    }
}

/// Immutable import intent. Credentials and route context are supplied only to
/// an explicit execution attempt and are never part of a stored request.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubmitJob {
    pub key: JobKey,
    pub publication_scope: String,
    pub target_node: String,
    pub plugin_id: String,
    pub artifact: String,
    pub space: ItemSpaceKey,
    pub parent_item_id: Option<String>,
    pub source: String,
    pub incremental: Option<IncrementalDiscovery>,
    /// Optional exact provider root pinned by a prior explicit inspection.
    pub expected_root: Option<SourceTarget>,
    pub name: String,
    pub max_file_bytes: u64,
}

impl SubmitJob {
    pub fn validate(&self) -> JobResult<()> {
        self.key.validate()?;
        validate_text(&self.publication_scope, 128)?;
        for value in [
            &self.target_node,
            &self.plugin_id,
            &self.artifact,
            &self.space.app_id,
            &self.space.workspace_id,
        ] {
            validate_text(value, 256)?;
        }
        validate_text(&self.source, 4096)?;
        validate_name(&self.name)?;
        if let Some(bounds) = &self.incremental {
            bounds.validate()?;
            if self
                .expected_root
                .as_ref()
                .is_some_and(|root| !root.directory)
            {
                return Err(JobError::Invalid(
                    "incremental discovery requires a directory",
                ));
            }
        }
        if let Some(root) = &self.expected_root {
            root.validate()?;
            if !root.directory && root.version.is_empty() {
                return Err(JobError::Invalid("expected file root requires a version"));
            }
        }
        if let Some(parent) = &self.parent_item_id {
            validate_uuid(parent)?;
        }
        if self.max_file_bytes == 0 || self.max_file_bytes > i64::MAX as u64 {
            return Err(JobError::Invalid("invalid per-file disk limit"));
        }
        Ok(())
    }

    pub fn digest(&self) -> JobResult<String> {
        self.validate()?;
        Ok(blake3::hash(&self.encode_control()?).to_hex().to_string())
    }
}

impl JobKey {
    pub fn validate(&self) -> JobResult<()> {
        validate_text(&self.namespace, 128)?;
        validate_text(&self.command_id, 128)
    }

    /// A bounded host request identity independent of user-facing names.
    pub fn request_id(&self) -> JobResult<String> {
        self.validate()?;
        Ok(blake3::hash(&encode(self)?).to_hex().to_string())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobState {
    Pending,
    Running,
    Paused,
    Completed,
    Cancelled,
    Failed,
}

impl JobState {
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Cancelled | Self::Failed)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FailureKind {
    Authentication,
    Route,
    Provider,
    Protocol,
    SourceChanged,
    Disk,
    Database,
    Item,
    Capacity,
    Worker,
}

/// Queryable diagnostic data, never emitted to a log by the jobs store.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobFailure {
    pub kind: FailureKind,
    pub operation: String,
    pub detail: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(remote = "Self")]
pub struct JobSnapshot {
    pub request: SubmitJob,
    pub request_digest: String,
    pub state: JobState,
    pub paused_by_user: bool,
    pub attempt: u64,
    pub worker_id: Option<String>,
    pub lease_until_ms: Option<i64>,
    pub revision: u64,
    pub root_target: Option<String>,
    /// Proposed by the root's terminal page. Product checkpoint promotion follows projection.
    pub candidate_checkpoint: Option<Vec<u8>>,
    pub confirmed_skips: u64,
    #[serde(default)]
    pub skip_counts: SkipCounts,
    pub targets: u64,
    pub placements: u64,
    pub published_files: u64,
    pub published_bytes: u64,
    pub failure: Option<JobFailure>,
}

/// One absolute writer receipt for a specific target and staged file.
pub struct TransferCheckpoint {
    pub target: String,
    pub stage: String,
    pub bytes: u64,
}

#[cfg(not(target_arch = "wasm32"))]
pub struct JobCheckpoints<'a> {
    pub claim: &'a JobClaim,
    pub updates: &'a [TransferCheckpoint],
    pub renew_ms: u32,
}

/// Durable byte and discovery counters for the whole job.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobTransfer {
    pub bytes_done_total: u64,
    pub bytes_retried: u64,
    pub known_bytes: u64,
    pub files_known: u64,
    pub files_without_size: u64,
    pub directories_pending: u64,
}

#[cfg(not(target_arch = "wasm32"))]
pub type TargetPublishHook =
    for<'a> fn(
        &'a sea_orm::DatabaseTransaction,
        &'a SubmitJob,
        &'a SourceTarget,
        &'a str,
    ) -> futures::future::BoxFuture<'a, JobResult<Option<SkipReason>>>;

#[cfg(not(target_arch = "wasm32"))]
pub type TargetExclusionCheck =
    for<'a> fn(
        &'a sea_orm::DatabaseTransaction,
        &'a SubmitJob,
        &'a str,
    ) -> futures::future::BoxFuture<'a, JobResult<Option<SkipReason>>>;

#[cfg(not(target_arch = "wasm32"))]
pub type TargetReuseCandidates =
    for<'a> fn(
        &'a sea_orm::DatabaseTransaction,
        &'a SubmitJob,
        &'a SourceTarget,
    ) -> futures::future::BoxFuture<'a, JobResult<Vec<PublicationRef>>>;

/// Optional transfer coordination across distinct publications. Both callbacks
/// must enforce the same host authorization, attachment and rendition identity.
/// Candidates are queried read-only after acquiring the key and again when
/// pinning Ready bytes. Neither callback may wait on other transfers.
#[cfg(not(target_arch = "wasm32"))]
#[derive(Clone, Copy)]
pub struct TargetReuse {
    /// Stable host-approved identity including version. None disables sharing.
    pub key: fn(&SubmitJob, &SourceTarget) -> JobResult<Option<String>>,
    /// Return up to 128 references. A larger result disables reuse.
    pub candidates: TargetReuseCandidates,
}

/// Host policy for publication ownership and incremental exclusions.
#[cfg(not(target_arch = "wasm32"))]
#[derive(Clone, Copy)]
pub struct TargetExclusion {
    /// Stable host identity. Delivery replay retains only this key after compaction.
    pub identity: fn(&SubmitJob, &SourceTarget) -> JobResult<Option<String>>,
    /// Pure read-only exclusion check suitable for deferred pre-download transactions
    /// and post-publication placement checks.
    pub excluded: TargetExclusionCheck,
    /// Optional write-phase check and ownership reservation executed inside
    /// `publish_in_transaction` under the ledger write fence right before
    /// `weft_publication_object` / `SetFile` commits. A skip applies only to
    /// incremental requests. Errors abort the transaction for all requests.
    pub before_publish: Option<TargetPublishHook>,
    pub reuse: Option<TargetReuse>,
}

#[cfg(not(target_arch = "wasm32"))]
impl TargetExclusion {
    pub(super) async fn check(
        self,
        tx: &sea_orm::DatabaseTransaction,
        request: &SubmitJob,
        source: &SourceTarget,
    ) -> JobResult<Option<SkipReason>> {
        match (self.identity)(request, source)? {
            Some(key) => (self.excluded)(tx, request, &key).await,
            None => Ok(None),
        }
    }

    pub(super) async fn check_for_publish(
        self,
        tx: &sea_orm::DatabaseTransaction,
        request: &SubmitJob,
        source: &SourceTarget,
    ) -> JobResult<Option<SkipReason>> {
        match (self.identity)(request, source)? {
            Some(key) => match self.before_publish {
                Some(hook) => {
                    let excluded = hook(tx, request, source, &key).await?;
                    Ok(excluded.filter(|_| request.incremental.is_some()))
                }
                None if request.incremental.is_some() => (self.excluded)(tx, request, &key).await,
                None => Ok(None),
            },
            None => Ok(None),
        }
    }
}

/// The private random token is not exposed through snapshots or Debug output.
#[cfg(not(target_arch = "wasm32"))]
#[derive(Clone)]
pub struct JobClaim {
    pub(super) snapshot: JobSnapshot,
    pub(super) transfer: JobTransfer,
    pub(super) token: String,
    pub(crate) exclusion: Option<TargetExclusion>,
}

/// Expected current claim identity checked atomically under the job row lock
/// during `JobStore::adopt_lease_for_handoff`, ensuring a delayed handoff can
/// never supersede a newer claim.
#[derive(Clone, PartialEq, Eq)]
pub struct HandoffClaimExpectation {
    pub attempt: i64,
    pub worker_id: String,
    pub claim_token: Option<String>,
}

impl std::fmt::Debug for HandoffClaimExpectation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HandoffClaimExpectation")
            .field("attempt", &self.attempt)
            .field("worker_id", &self.worker_id)
            .field("has_claim_token", &self.claim_token.is_some())
            .finish()
    }
}

/// Expected current claim identity checked atomically under the job row lock
/// during `JobStore::reclaim_interrupted_handoff_lease`, preventing a stale or
/// replayed reclaim from superseding a valid same-attempt adoption.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExpectedClaimPrecondition {
    pub worker_id: String,
    pub revision: u64,
}

/// Authoritative snapshot of a currently running job's database claim identity,
/// used to construct an [`ExpectedClaimPrecondition`] for interrupted-handoff
/// lease reclaim.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CurrentClaimSnapshot {
    pub attempt: u64,
    pub worker_id: String,
    pub revision: u64,
}

impl CurrentClaimSnapshot {
    pub fn precondition(&self) -> ExpectedClaimPrecondition {
        ExpectedClaimPrecondition {
            worker_id: self.worker_id.clone(),
            revision: self.revision,
        }
    }
}

/// Bearer proof for an authenticated transport. Never log or persist this value.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JobLeaseProof {
    pub key: JobKey,
    pub attempt: u64,
    pub token: String,
}

#[cfg(not(target_arch = "wasm32"))]
impl JobClaim {
    pub fn with_target_exclusion(mut self, exclusion: TargetExclusion) -> Self {
        self.exclusion = (self.snapshot.request.incremental.is_some()
            || exclusion.before_publish.is_some()
            || exclusion.reuse.is_some())
        .then_some(exclusion);
        self
    }

    pub fn lease_proof(&self) -> JobLeaseProof {
        JobLeaseProof {
            key: self.snapshot.request.key.clone(),
            attempt: self.snapshot.attempt,
            token: self.token.clone(),
        }
    }

    pub fn snapshot(&self) -> &JobSnapshot {
        &self.snapshot
    }

    pub fn transfer(&self) -> &JobTransfer {
        &self.transfer
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceTarget {
    pub id: String,
    pub name: String,
    pub version: String,
    pub size: Option<u64>,
    pub directory: bool,
    /// Public provider data for projection, opaque to Weft.
    pub public_metadata: Vec<u8>,
}

/// Durable contents of one directory frame. An empty next cursor closes the listing.
#[derive(Default)]
pub struct DiscoveryPage<'a> {
    pub next_cursor: &'a [u8],
    pub targets: &'a [SourceTarget],
    pub checkpoints: &'a [weft_plugin_sdk::TargetCheckpoint],
    pub candidate_checkpoint: &'a [u8],
    pub confirmed_skips: u64,
    pub skip_counts: &'a [weft_plugin_sdk::DiscoverySkip],
}

impl DiscoveryPage<'_> {
    pub(super) fn check_size(&self) -> JobResult<()> {
        let invalid = || JobError::Invalid("discovery page exceeds 1 MiB");
        let mut frame = weft_plugin_sdk::DiscoveryFrame {
            cursor: self.next_cursor.to_vec(),
            candidate_checkpoint: self.candidate_checkpoint.to_vec(),
            confirmed_skips: self.confirmed_skips,
            skip_counts: self.skip_counts.to_vec(),
            ..Default::default()
        };
        let mut payload = self.next_cursor.len() + self.candidate_checkpoint.len();
        for source in self.targets {
            source.validate()?;
            payload += source.id.len()
                + source.name.len()
                + source.version.len()
                + source.public_metadata.len();
            // Bound allocation before copying even for a direct native submitter.
            if payload > MAX_CONTROL_BYTES {
                return Err(invalid());
            }
            frame.targets.push(weft_plugin_sdk::Target {
                id: source.id.clone(),
                display_name: source.name.clone(),
                version: source.version.clone(),
                directory: source.directory,
                size: source.size,
                public_metadata: source.public_metadata.clone(),
                ..Default::default()
            });
        }
        for boundary in self.checkpoints {
            payload = payload
                .saturating_add(boundary.target_id.len())
                .saturating_add(boundary.checkpoint.len());
            if payload > MAX_CONTROL_BYTES {
                return Err(invalid());
            }
            frame.checkpoints.push(boundary.clone());
        }
        weft_plugin_sdk::check_control(&frame).map_err(|_| invalid())?;
        weft_plugin_sdk::check_target_checkpoints(&frame)
            .map_err(|_| JobError::Invalid("invalid target checkpoint"))
    }
}

impl SourceTarget {
    pub fn key(&self) -> String {
        blake3::hash(self.id.as_bytes()).to_hex().to_string()
    }

    /// True when this target carries durable projection responsibility:
    /// every File target (`!directory`) and every zero-media pure-work metadata
    /// target (`directory && !public_metadata.is_empty()`).
    pub fn is_projectable(&self) -> bool {
        !self.directory || !self.public_metadata.is_empty()
    }

    pub fn validate(&self) -> JobResult<()> {
        validate_text(&self.id, 4096)?;
        validate_name(&self.name)?;
        if self.public_metadata.len() > MAX_CONTROL_BYTES {
            return Err(JobError::Invalid("public metadata exceeds its budget"));
        }
        if self.version.len() > 4096 || self.size.is_some_and(|size| size > i64::MAX as u64) {
            return Err(JobError::Invalid(
                "source version or size exceeds its budget",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PublishIntent {
    /// External Ready proof, never the destination publication's base.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reused_from: Option<PublicationRef>,
    pub file: Option<ItemFile>,
    pub digest: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TargetCheckpoint {
    pub position: u64,
    pub checkpoint: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TargetSnapshot {
    pub key: String,
    pub source: SourceTarget,
    pub parent_item_id: Option<String>,
    pub name: String,
    pub cursor: Vec<u8>,
    pub enumerated: bool,
    pub item_id: Option<String>,
    pub edge_id: Option<String>,
    pub stage_name: Option<String>,
    pub staged_bytes: u64,
    /// Maximum byte position durably reached across all attempts.
    pub high_water_bytes: u64,
    pub intent: Option<PublishIntent>,
    pub sealed: bool,
    pub publication: Option<PublicationReceipt>,
    pub projected: bool,
    /// The host deliberately skipped this file under the job's claim.
    pub excluded: bool,
    pub failure: Option<JobFailure>,
    pub checkpoint_before: Option<TargetCheckpoint>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PlacementSnapshot {
    pub parent_item_id: String,
    pub target_key: String,
    pub name: String,
    pub publication: Option<PublicationPlacementReceipt>,
    pub edge_id: Option<String>,
    pub excluded: bool,
}

#[derive(Clone, Debug, thiserror::Error)]
pub enum JobError {
    #[error("invalid job request: {0}")]
    Invalid(&'static str),
    #[error("job identity or immutable intent conflicts")]
    Conflict,
    #[error("persistent job or target budget exhausted")]
    Capacity,
    #[error("reason=file_size_limit observed_bytes={observed} limit_bytes={limit}")]
    FileSizeLimit { observed: u64, limit: u64 },
    #[error("job or target not found")]
    NotFound,
    #[error("job claim is expired, cancelled, or superseded")]
    LeaseLost,
    #[error("job writer epoch is fenced")]
    Fenced,
    #[error("job schema or durable intent is inconsistent")]
    Schema,
    #[error("pinned provider identity, version, or size changed")]
    SourceChanged,
    #[error(transparent)]
    Item(ItemError),
    #[error("{primary}; job cleanup also failed: {cleanup}")]
    Cleanup {
        #[source]
        primary: Arc<JobError>,
        cleanup: Arc<JobError>,
    },
    #[error("job database operation failed")]
    Database(#[from] weft_storage::DatabaseError),
}

impl From<ItemError> for JobError {
    fn from(error: ItemError) -> Self {
        match error {
            ItemError::Fenced => Self::Fenced,
            other => Self::Item(other),
        }
    }
}

impl From<sea_orm::DbErr> for JobError {
    fn from(error: sea_orm::DbErr) -> Self {
        Self::Database(error.into())
    }
}

pub type JobResult<T> = Result<T, JobError>;

pub(super) fn validate_text(value: &str, limit: usize) -> JobResult<()> {
    if value.is_empty() || value.len() > limit || value.contains('\0') {
        Err(JobError::Invalid(
            "empty, overlong, or NUL-containing identity",
        ))
    } else {
        Ok(())
    }
}

pub(super) fn validate_name(value: &str) -> JobResult<()> {
    validate_text(value, weft_storage::items::MAX_ITEM_TITLE_BYTES)?;
    if matches!(value, "." | "..") || value.contains('/') {
        return Err(JobError::Invalid("invalid entry name"));
    }
    // The Item command validates and normalizes NFC using the shared rules.
    Ok(())
}

pub(super) fn validate_uuid(value: &str) -> JobResult<()> {
    let parsed =
        uuid::Uuid::parse_str(value).map_err(|_| JobError::Invalid("invalid Item UUID"))?;
    if parsed.to_string() != value {
        return Err(JobError::Invalid("Item UUID is not canonical"));
    }
    Ok(())
}

pub(super) fn encode(value: &impl Serialize) -> JobResult<Vec<u8>> {
    let bytes = serde_json::to_vec(value).map_err(|_| JobError::Schema)?;
    if bytes.len() > MAX_CONTROL_BYTES {
        return Err(JobError::Invalid("job record exceeds 1 MiB"));
    }
    Ok(bytes)
}

/// Only the three records carrying opaque provider bytes use binary encoding.
/// Their bounded IDs, names, sizes and field lengths fit in the extra 16 KiB.
pub(super) trait ControlRecord: Serialize + serde::de::DeserializeOwned {
    const MAX_BYTES: usize = MAX_CONTROL_BYTES + 16 * 1024;

    fn encode_control(&self) -> JobResult<Vec<u8>> {
        let bytes = postcard::to_allocvec(self).map_err(|_| JobError::Schema)?;
        if bytes.len() > Self::MAX_BYTES {
            return Err(JobError::Invalid("provider record exceeds its budget"));
        }
        Ok(bytes)
    }

    fn decode_control(bytes: &[u8]) -> JobResult<Self> {
        if bytes.len() > Self::MAX_BYTES {
            return Err(JobError::Schema);
        }
        let value: Self = postcard::from_bytes(bytes).map_err(|_| JobError::Schema)?;
        if value.encode_control().map_err(|_| JobError::Schema)? != bytes {
            return Err(JobError::Schema);
        }
        Ok(value)
    }
}

impl ControlRecord for SourceTarget {}

impl ControlRecord for SubmitJob {
    // The expected root and listing bounds originate in two independent wire messages.
    const MAX_BYTES: usize = 2 * (MAX_CONTROL_BYTES + 16 * 1024);
}

pub(super) fn decode<T: serde::de::DeserializeOwned + Serialize>(bytes: &[u8]) -> JobResult<T> {
    if bytes.len() > MAX_CONTROL_BYTES {
        return Err(JobError::Schema);
    }
    let value: T = serde_json::from_slice(bytes).map_err(|_| JobError::Schema)?;
    // jobs2 writes one canonical encoding. Unknown fields or shapes must not be
    // silently discarded by nested shared DTOs that allow unknown JSON fields.
    if serde_json::to_vec(&value)
        .map_err(|_| JobError::Schema)?
        .as_slice()
        != bytes
    {
        return Err(JobError::Schema);
    }
    Ok(value)
}

/// Stable publication identity, independent of a command or provider attempt.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PublicationRef {
    pub namespace: String,
    pub publication_scope: String,
    pub target_key: String,
}

impl PublicationRef {
    pub fn validate(&self) -> JobResult<()> {
        validate_text(&self.namespace, 128)?;
        validate_text(&self.publication_scope, 128)?;
        if !valid_digest(&self.target_key) {
            return Err(JobError::Invalid("invalid target key"));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PublicationObject {
    pub reference: PublicationRef,
    pub revision: u64,
    pub item_id: String,
    pub source_version: String,
    pub kind: ItemContentKind,
    pub file: Option<ItemFile>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PublicationEffect {
    Created,
    Updated,
    Unchanged,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PublicationReceipt {
    pub object: PublicationObject,
    pub effect: PublicationEffect,
    pub item_receipt: Option<ItemBatchReceipt>,
    /// UTC milliseconds captured by the File's first publication transaction.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_published_at_ms: Option<i64>,
    /// UTC milliseconds for an update that replaced the previously published bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replaced_at_ms: Option<i64>,
}

/// A single verified file delivered to its registered target and primary placement.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileDelivery {
    pub command_id: String,
    pub publication_scope: String,
    pub target_key: String,
    pub source_version: String,
    pub parent_item_id: Option<String>,
    pub name: String,
    pub file: ItemFile,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PublicationPlacementReceipt {
    pub object: PublicationRef,
    pub item_id: String,
    pub parent_item_id: String,
    pub edge_id: String,
    pub created: bool,
    pub item_receipt: Option<ItemBatchReceipt>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(remote = "Self", deny_unknown_fields)]
pub struct CompletedJobReceipt {
    pub key: JobKey,
    pub request_digest: String,
    pub root: PublicationRef,
    pub root_item_id: String,
    pub root_object_revision: u64,
    pub candidate_checkpoint: Option<Vec<u8>>,
    pub confirmed_skips: u64,
    #[serde(default, with = "super::skips::receipt_counts")]
    pub skip_counts: SkipCounts,
    pub targets: u64,
    pub placements: u64,
    pub published_files: u64,
    pub published_bytes: u64,
}

/// Bounded durable receipt retained after compacting a permanently settled
/// `Failed` or `Cancelled` command. Preserves identity digest, skip attribution,
/// counters, and failure diagnostic without retaining the full request or target rows.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(remote = "Self", deny_unknown_fields)]
pub struct SettledJobReceipt {
    pub key: JobKey,
    pub request_digest: String,
    pub state: JobState,
    pub attempt: u64,
    pub revision: u64,
    pub root_target: Option<String>,
    pub candidate_checkpoint: Option<Vec<u8>>,
    pub confirmed_skips: u64,
    #[serde(default)]
    pub skip_counts: SkipCounts,
    pub targets: u64,
    pub placements: u64,
    pub published_files: u64,
    pub published_bytes: u64,
    pub failure: Option<JobFailure>,
}

/// Compaction preserves a command's exact digest and result, not its full request.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "details", content = "value", rename_all = "snake_case")]
pub enum JobRecord {
    Full(Box<JobSnapshot>),
    Compacting(CompletedJobReceipt),
    Compacted(CompletedJobReceipt),
    CompactingUnsuccessful(Box<SettledJobReceipt>),
    CompactedUnsuccessful(Box<SettledJobReceipt>),
}

impl JobRecord {
    pub fn key(&self) -> &JobKey {
        match self {
            Self::Full(value) => &value.request.key,
            Self::Compacting(value) | Self::Compacted(value) => &value.key,
            Self::CompactingUnsuccessful(value) | Self::CompactedUnsuccessful(value) => &value.key,
        }
    }
    pub fn request_digest(&self) -> &str {
        match self {
            Self::Full(value) => &value.request_digest,
            Self::Compacting(value) | Self::Compacted(value) => &value.request_digest,
            Self::CompactingUnsuccessful(value) | Self::CompactedUnsuccessful(value) => {
                &value.request_digest
            }
        }
    }
    pub fn state(&self) -> JobState {
        match self {
            Self::Full(value) => value.state,
            Self::Compacting(_) | Self::Compacted(_) => JobState::Completed,
            Self::CompactingUnsuccessful(value) | Self::CompactedUnsuccessful(value) => value.state,
        }
    }
    /// Explicitly require retained details; a compacted command never becomes a new job.
    pub fn into_full(self) -> JobResult<JobSnapshot> {
        match self {
            Self::Full(value) => Ok(*value),
            _ => Err(JobError::Invalid("job details are compacting or compacted")),
        }
    }
}

pub(super) fn valid_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OfflineJobRecoveryPage {
    pub jobs: Vec<JobKey>,
    pub through: Option<JobKey>,
    pub exhausted: bool,
}

/// Maximum number of offline version-pin entries accepted per registration batch.
pub const MAX_OFFLINE_VERSION_PIN_BATCH: usize = 1024;

/// Explicit scope binding for offline version-pin ledger registration.
/// Matches the exact publication scope fields enforced on live `SubmitJob` admissions.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OfflineVersionPinScope {
    pub namespace: String,
    pub publication_scope: String,
    pub plugin_id: String,
    pub target_node: String,
    pub space: ItemSpaceKey,
}

impl OfflineVersionPinScope {
    pub fn validate(&self) -> JobResult<()> {
        validate_text(&self.namespace, 128)?;
        validate_text(&self.publication_scope, 128)?;
        for value in [
            &self.plugin_id,
            &self.target_node,
            &self.space.app_id,
            &self.space.workspace_id,
        ] {
            validate_text(value, 256)?;
        }
        Ok(())
    }
}

/// One offline version-pin entry binding a provider's canonical target identity and
/// immutable version pin to an existing, alive, locally `Ready` File Item.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OfflineVersionPinEntry {
    pub scope: OfflineVersionPinScope,
    /// Provider's canonical target identifier (`SourceTarget.id`).
    pub canonical_id: String,
    /// Optional expected `target_key`; when supplied, must equal `blake3(canonical_id)`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_key: Option<String>,
    /// Non-empty immutable provider version pin (`SourceTarget.version`).
    pub version_pin: String,
    /// Existing alive `ItemContentKind::File` UUID in `scope.space`.
    pub item_id: String,
    /// Expected content hash (64 lowercase hex blake3 digest).
    pub file_hash: String,
    /// Expected content size in bytes.
    pub file_size: u64,
}

impl OfflineVersionPinEntry {
    pub fn target_key(&self) -> String {
        blake3::hash(self.canonical_id.as_bytes())
            .to_hex()
            .to_string()
    }

    pub fn validate(&self) -> JobResult<String> {
        self.scope.validate()?;
        validate_text(&self.canonical_id, 4096)?;
        validate_text(&self.version_pin, 4096)?;
        validate_uuid(&self.item_id)?;
        if !valid_digest(&self.file_hash) || self.file_size > i64::MAX as u64 {
            return Err(JobError::Invalid("invalid offline version pin file digest"));
        }
        let derived = self.target_key();
        if let Some(expected) = &self.target_key
            && expected != &derived
        {
            return Err(JobError::Invalid(
                "offline version pin target_key does not match canonical_id",
            ));
        }
        Ok(derived)
    }
}

/// Per-entry disposition returned by offline version-pin registration.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OfflineVersionPinOutcome {
    /// Newly registered in the publication ledger.
    Inserted,
    /// Identical scope, target, version pin, item, hash, and size already registered.
    AlreadyPresent,
    /// Existing ledger entry or referenced item disagrees on identity, version, hash, or size.
    ConflictDifferentHash,
    /// Referenced File item is missing/not alive or lacks a verified local `Ready` blob.
    SkippedNotReady,
}

/// Aggregated counters and per-entry dispositions for an offline version-pin batch.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct OfflineVersionPinReport {
    pub inserted: u64,
    pub already_present: u64,
    pub conflict_different_hash: u64,
    pub skipped_not_ready: u64,
    pub outcomes: Vec<OfflineVersionPinOutcome>,
}

impl OfflineVersionPinReport {
    pub(super) fn record(&mut self, outcome: OfflineVersionPinOutcome) {
        match outcome {
            OfflineVersionPinOutcome::Inserted => self.inserted += 1,
            OfflineVersionPinOutcome::AlreadyPresent => self.already_present += 1,
            OfflineVersionPinOutcome::ConflictDifferentHash => self.conflict_different_hash += 1,
            OfflineVersionPinOutcome::SkippedNotReady => self.skipped_not_ready += 1,
        }
        self.outcomes.push(outcome);
    }
}
