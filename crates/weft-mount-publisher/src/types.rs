use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use weft_mount_catalog::{CatalogCursor, Entry, OccurrenceId};

/// The existing host writer's durable identity, not a second dirty journal.
/// The revision must change for every committed mutation, even if size repeats.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InspectWriteRevision {
    pub session_id: String,
    pub durable_revision: u64,
}

/// One coherent sample of the current applied file and its authoritative size.
/// A dirty size is valid only for a writer pinned to this exact Item/file version.
/// After sealing, reread the current catalog instead of reusing the old base.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InspectSnapshot {
    pub entry: Entry,
    pub size: u64,
    pub write_revision: Option<InspectWriteRevision>,
}

/// Samples only ordinary file inspection, never publication or callback state.
/// Release all host mutation/SQL gates before returning: the intervening native
/// stat can reenter the host through filesystem attribute callbacks.
pub type Inspector =
    Arc<dyn Fn(OccurrenceId) -> BoxFuture<'static, crate::Result<InspectSnapshot>> + Send + Sync>;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Direction {
    Forward,
    Revert,
}

/// Capture at the actual native handler's entrance, before awaiting SQL or IPC.
/// A retired ticket cannot be reclassified using a newer active syscall.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CallbackTicket {
    pub session_id: String,
    pub operation_id: String,
    pub step: u64,
    pub direction: Direction,
}

/// One host-confirmed mounted session. Detach and a new attach change its UUID;
/// the path alone is never a session identity or permission to accept callbacks.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MountedSession {
    pub mount_id: String,
    pub session_id: String,
}

/// Observation of one bounded reconciliation round, not a remote sync receipt.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Progress {
    pub cursor: CatalogCursor,
    pub target: CatalogCursor,
    pub scanned: u32,
    pub published: u32,
    pub more: bool,
    pub mounted: bool,
}
