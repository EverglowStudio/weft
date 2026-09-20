use crate::items::{ItemFile, ItemMutation, ItemSpaceKey};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

pub const MAX_JOBS: u32 = 4096;
pub const MAX_TARGETS: u64 = 1_000_000;
pub const MAX_PAGE: u32 = 128;
pub const MAX_CONTROL_BYTES: usize = 1024 * 1024;
pub const MIN_LEASE_MS: u32 = 100;
pub const MAX_LEASE_MS: u32 = 60_000;

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct JobKey {
    pub namespace: String,
    pub command_id: String,
}

/// Immutable import intent. Credentials and route context are supplied only to
/// an explicit execution attempt and are never part of a stored request.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubmitJob {
    pub key: JobKey,
    pub target_node: String,
    pub plugin_id: String,
    pub artifact: String,
    pub space: ItemSpaceKey,
    pub parent_item_id: Option<String>,
    pub source: String,
    pub name: String,
    pub max_file_bytes: u64,
}

impl SubmitJob {
    pub fn validate(&self) -> JobResult<()> {
        self.key.validate()?;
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
        Ok(blake3::hash(&encode(self)?).to_hex().to_string())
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
pub struct JobSnapshot {
    pub request: SubmitJob,
    pub request_digest: String,
    pub state: JobState,
    pub attempt: u64,
    pub worker_id: Option<String>,
    pub lease_until_ms: Option<i64>,
    pub revision: u64,
    pub root_target: Option<String>,
    pub targets: u64,
    pub placements: u64,
    pub published_files: u64,
    pub published_bytes: u64,
    pub failure: Option<JobFailure>,
}

/// The private random token is not exposed through snapshots or Debug output.
#[cfg(not(target_arch = "wasm32"))]
#[derive(Clone)]
pub struct JobClaim {
    pub(super) snapshot: JobSnapshot,
    pub(super) token: String,
}

#[cfg(not(target_arch = "wasm32"))]
impl JobClaim {
    pub fn snapshot(&self) -> &JobSnapshot {
        &self.snapshot
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceTarget {
    pub id: String,
    pub name: String,
    pub version: String,
    pub size: Option<u64>,
    pub directory: bool,
}

impl SourceTarget {
    pub fn key(&self) -> String {
        blake3::hash(self.id.as_bytes()).to_hex().to_string()
    }

    pub fn validate(&self) -> JobResult<()> {
        validate_text(&self.id, 4096)?;
        validate_name(&self.name)?;
        if self.version.len() > 4096 || self.size.is_some_and(|size| size > i64::MAX as u64) {
            return Err(JobError::Invalid(
                "source version or size exceeds its budget",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PublishIntent {
    pub command_id: String,
    pub mutations: Vec<ItemMutation>,
    pub file: Option<ItemFile>,
    pub digest: String,
}

impl PublishIntent {
    pub fn new(
        command_id: String,
        mutations: Vec<ItemMutation>,
        file: Option<ItemFile>,
    ) -> JobResult<Self> {
        validate_text(&command_id, 128)?;
        let digest = blake3::hash(&encode(&(&mutations, &file))?)
            .to_hex()
            .to_string();
        Ok(Self {
            command_id,
            mutations,
            file,
            digest,
        })
    }

    pub fn validate(&self) -> JobResult<()> {
        if Self::new(
            self.command_id.clone(),
            self.mutations.clone(),
            self.file.clone(),
        )?
        .digest
            != self.digest
        {
            return Err(JobError::Schema);
        }
        Ok(())
    }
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
    pub intent: Option<PublishIntent>,
    pub sealed: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PlacementSnapshot {
    pub parent_item_id: String,
    pub target_key: String,
    pub name: String,
    pub intent: Option<PublishIntent>,
    pub edge_id: Option<String>,
}

#[derive(Clone, Debug, thiserror::Error)]
pub enum JobError {
    #[error("invalid job request: {0}")]
    Invalid(&'static str),
    #[error("job identity or immutable intent conflicts")]
    Conflict,
    #[error("persistent job or target budget exhausted")]
    Capacity,
    #[error("job or target not found")]
    NotFound,
    #[error("job claim is expired, cancelled, or superseded")]
    LeaseLost,
    #[error("job schema or durable intent is inconsistent")]
    Schema,
    #[error("pinned provider identity, version, or size changed")]
    SourceChanged,
    #[error("job database operation failed")]
    Database(#[source] Arc<sea_orm::DbErr>),
}

impl From<sea_orm::DbErr> for JobError {
    fn from(error: sea_orm::DbErr) -> Self {
        Self::Database(Arc::new(error))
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
    validate_text(value, crate::items::MAX_ITEM_TITLE_BYTES)?;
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

#[cfg(not(target_arch = "wasm32"))]
pub(super) fn decode<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> JobResult<T> {
    if bytes.len() > MAX_CONTROL_BYTES {
        return Err(JobError::Schema);
    }
    serde_json::from_slice(bytes).map_err(|_| JobError::Schema)
}
