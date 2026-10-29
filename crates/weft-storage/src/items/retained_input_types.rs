//! Durable ownership of a local, committed metadata input.
use super::{ItemReadVersion, ItemSpaceKey};
use serde::{Deserialize, Serialize};

/// Durable owner rows per space, not directories or distinct revisions. Lazy
/// descendants share their generation owner without acquiring additional rows.
pub const MAX_RETAINED_ITEM_INPUTS: u32 = 128;
pub const MAX_RETAINED_ITEM_ROWS: u64 = 1_000_000;
/// Conservative logical payload charge, independent of database page allocation.
pub const MAX_RETAINED_ITEM_BYTES: u64 = 512 * 1024 * 1024;
pub const MAX_RETAINED_PRUNE_ROWS: u32 = 128;

/// An actual persisted owner, not authority to open an arbitrary historical head.
/// Hosts must explicitly release it after publication and accepted readers drain.
/// Cloning this value does not acquire ownership. A host's accepted callback
/// leases must keep the generation's durable owner alive until they have drained.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetainedItemInput {
    pub database_id: String,
    pub space: ItemSpaceKey,
    pub version: ItemReadVersion,
    pub retention_id: String,
}

/// A request-local choice. Current never acquires a retainer or reads history.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    content = "input",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum ItemReadPoint {
    #[default]
    Current,
    Retained(RetainedItemInput),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RetainedInputPrunePage {
    pub removed_rows: u32,
    pub removed_bytes: u64,
    /// Another bounded prune call can retire more rows immediately.
    pub has_more: bool,
}
