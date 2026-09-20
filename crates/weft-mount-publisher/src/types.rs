use serde::{Deserialize, Serialize};
use weft_mount_catalog::CatalogCursor;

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
