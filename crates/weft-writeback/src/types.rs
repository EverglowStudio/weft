use crate::{Error, Result};
use serde::{Deserialize, Serialize};
use weft_core::files::{CHUNK_SIZE, Manifest};
use weft_storage::items::{ItemFile, ItemSpaceKey};

pub const MAX_WRITE_BYTES: usize = CHUNK_SIZE;
pub const MAX_PAGE: u32 = 128;
pub const QUEUE_CAPACITY: usize = 16;
pub(crate) const FORMAT: u32 = 2;
pub(crate) const MAX_RECORD_BYTES: usize = 16 * 1024;

#[derive(Clone, Debug)]
pub struct Limits {
    /// Charged logical work-file size plus retained redo payload bytes.
    /// CAS publication needs additional free disk space outside this budget.
    pub max_dirty_bytes: u64,
    /// Includes closed but unacknowledged and pinned versions, not just open writers.
    pub max_sessions: u32,
    /// Durable idempotency receipts are retained until explicit session retirement.
    pub max_operations_per_session: u32,
}

impl Limits {
    pub(crate) fn validate(&self) -> Result<()> {
        if self.max_dirty_bytes == 0
            || self.max_dirty_bytes > i64::MAX as u64
            || self.max_sessions == 0
            || self.max_sessions > i32::MAX as u32
            || self.max_operations_per_session == 0
            || self.max_operations_per_session > i32::MAX as u32
        {
            return Err(Error::Invalid("invalid writeback limits"));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OpenWrite {
    /// Stable caller-generated UUID. Retrying it never creates another dirty copy.
    pub session_id: String,
    pub space: ItemSpaceKey,
    /// The canonical item returned by catalog open, never a path lookup at close.
    pub canonical_item_id: String,
    pub initial_file: ItemFile,
}

impl OpenWrite {
    pub(crate) fn validate(&self) -> Result<()> {
        uuid(&self.session_id)?;
        uuid(&self.canonical_item_id)?;
        for value in [&self.space.app_id, &self.space.workspace_id] {
            if value.is_empty() || value.len() > 128 || value.contains('\0') {
                return Err(Error::Invalid("invalid Item space"));
            }
        }
        validate_file(&self.initial_file)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Phase {
    Initializing,
    Dirty,
    Applying,
    Sealing,
    PendingPublish,
    Published,
    Retiring,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PendingVersion {
    pub operation_id: String,
    pub durable_revision: u64,
    pub expected_file: ItemFile,
    pub new_file: ItemFile,
    /// Present only after the caller's complete `weft-storage`/`weft-mount-catalog`/`weft-writeback` SQL transaction commits.
    pub catalog_revision: Option<u64>,
    /// Explicit acknowledgement supplied by the sync owner; never set by local close.
    pub remote_acknowledged: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Snapshot {
    pub request: OpenWrite,
    pub phase: Phase,
    pub durable_revision: u64,
    pub size: u64,
    pub operations: u32,
    pub retained_payload_bytes: u64,
    pub pending: Option<PendingVersion>,
}

impl Snapshot {
    /// Project the original published receipt, without querying the current Item.
    /// PendingPublish has not committed publication and never yields a receipt.
    pub fn published_receipt(&self) -> Result<Option<crate::FileReceipt>> {
        match self.phase {
            Phase::Published | Phase::Retiring => crate::publish::receipt(self).map(Some),
            _ => Ok(None),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MutationReceipt {
    pub operation_id: String,
    pub session_id: String,
    pub durable_revision: u64,
    pub size: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Mutation {
    Write {
        offset: u64,
        bytes: u32,
        hash: String,
    },
    Truncate {
        size: u64,
    },
}

impl Mutation {
    pub(crate) fn size_after(&self, before: u64) -> Result<u64> {
        let size = match self {
            Self::Write { bytes: 0, .. } => before,
            Self::Write { offset, bytes, .. } => before.max(
                offset
                    .checked_add(u64::from(*bytes))
                    .ok_or(Error::Capacity)?,
            ),
            Self::Truncate { size } => *size,
        };
        if size > i64::MAX as u64 {
            return Err(Error::Capacity);
        }
        Ok(size)
    }
    pub(crate) fn payload_bytes(&self) -> u64 {
        match self {
            Self::Write { bytes, .. } => u64::from(*bytes),
            Self::Truncate { .. } => 0,
        }
    }
}

pub(crate) fn validate_file(file: &ItemFile) -> Result<()> {
    Manifest {
        hash: file.hash.clone(),
        size: file.size,
    }
    .validate()?;
    if file.media_type.len() > 256 || file.media_type.contains('\0') {
        return Err(Error::Invalid("invalid media type"));
    }
    Ok(())
}

pub(crate) fn uuid(value: &str) -> Result<()> {
    let parsed = uuid::Uuid::parse_str(value).map_err(|_| Error::Invalid("invalid UUID"))?;
    if parsed.to_string() != value {
        return Err(Error::Invalid("noncanonical UUID"));
    }
    Ok(())
}

pub(crate) fn encode<T: Serialize>(value: &T) -> Result<Vec<u8>> {
    let encoded = serde_json::to_vec(value).map_err(|_| Error::Schema)?;
    if encoded.len() > MAX_RECORD_BYTES {
        return Err(Error::Capacity);
    }
    Ok(encoded)
}

pub(crate) fn decode<T: serde::de::DeserializeOwned>(value: &[u8]) -> Result<T> {
    if value.len() > MAX_RECORD_BYTES {
        return Err(Error::Schema);
    }
    serde_json::from_slice(value).map_err(|_| Error::Schema)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Progress {
    Queued,
    Hydrating { completed: u64, total: u64 },
    Sealing { completed: u64, total: u64 },
    Committing,
    Complete,
}
