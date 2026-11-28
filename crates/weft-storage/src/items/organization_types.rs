//! Organization transport is a journal of logical writer operations, each spanning bounded native documents.
use super::{ItemBatchReceipt, ItemPeerVersion, ItemSpaceKey, ItemSpaceState, ItemVersion};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub const ITEM_ORGANIZATION_SCHEMA_VERSION: u32 = 6;
pub const MAX_ITEM_SHARD_RECORDS: usize = 4096;
/// Wire bound on fragment descriptors. Write admission uses encoded Updates and memory.
pub const MAX_ITEM_MANIFEST_PARTS: usize = 128;
pub const MAX_ITEM_CANDIDATE_BYTES: usize = 256 * 1024 * 1024;
pub const MAX_ITEM_ENTRY_SHARD_RECORDS: usize = 2_048;
pub const MAX_ITEM_SHARD_BYTES: usize = 8 * 1024 * 1024;
// New records leave room for edits. Reuse starts below the append ceiling so a
// compressed checkpoint cannot trigger another checkpoint after just a few inserts.
pub(super) const MAX_ITEM_SHARD_ALLOCATION_BYTES: usize = 6 * 1024 * 1024;
pub(super) const MAX_ITEM_SHARD_ALLOCATION_REUSE_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_ITEM_ASSEMBLY_BYTES: usize = 64 * 1024 * 1024;
pub const MAX_ITEM_MANIFEST_BYTES: usize = 1024 * 1024;
pub const MAX_ITEM_COMMAND_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_ITEM_FRAGMENT_CHUNK_BYTES: usize = 256 * 1024;
pub const MAX_ITEM_DEPENDENCIES: usize = 512;
pub const MAX_ITEM_POSITION_BYTES: usize = 256;
pub const MAX_ITEM_TIE_REPAIR: usize = 128;
pub const MAX_ITEM_RECOVERY_OPERATIONS: u32 = 128;
pub const DEFAULT_ITEM_CHECKPOINT_TAIL_BATCHES: u32 = 64;
pub const DEFAULT_ITEM_CHECKPOINT_TAIL_BYTES: usize = 2 * 1024 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ItemCheckpointPolicy {
    pub max_tail_batches: u32,
    pub max_tail_bytes: usize,
}

impl Default for ItemCheckpointPolicy {
    fn default() -> Self {
        Self {
            max_tail_batches: DEFAULT_ITEM_CHECKPOINT_TAIL_BATCHES,
            max_tail_bytes: DEFAULT_ITEM_CHECKPOINT_TAIL_BYTES,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ItemShardKind {
    Items,
    Entries,
}

impl ItemShardKind {
    pub(super) fn record_limit(self) -> usize {
        match self {
            Self::Items => MAX_ITEM_SHARD_RECORDS,
            Self::Entries => MAX_ITEM_ENTRY_SHARD_RECORDS,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ItemFragmentMeta {
    pub doc_id: String,
    pub kind: ItemShardKind,
    pub allocation_owner: u64,
    pub bytes: u32,
    pub hash: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ItemManifest {
    pub schema_version: u32,
    pub space: ItemSpaceKey,
    pub batch_id: String,
    /// One positive, contiguous operation number from this space's logical writer.
    pub writer: ItemPeerVersion,
    /// Logical applied prefixes observed before this operation, never a union of native document VVs.
    pub base_version: ItemVersion,
    pub dependencies: Vec<String>,
    pub parts: Vec<ItemFragmentMeta>,
    pub command_id: String,
    pub command_digest: Vec<u8>,
    /// Public result bound to the command that produced this operation.
    pub command_outcome: Vec<u8>,
    pub created_items: BTreeMap<String, String>,
    pub created_edges: BTreeMap<String, String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ItemFragmentChunk {
    pub batch_id: String,
    pub doc_id: String,
    /// A multiple of MAX_ITEM_FRAGMENT_CHUNK_BYTES. The last chunk contains the exact remainder.
    pub offset: u32,
    pub total_bytes: u32,
    pub hash: String,
    pub bytes: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ItemFragmentReceipt {
    pub state: ItemSpaceState,
    pub batch_id: String,
    pub doc_id: String,
    pub offset: u32,
    /// This particular chunk is durable; the operation can still lack its manifest or other fragments.
    pub durable: bool,
    pub duplicate: bool,
    pub operation: Option<ItemBatchReceipt>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ItemMissingFragment {
    pub doc_id: String,
    pub offsets: Vec<u32>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ItemPendingOperation {
    pub batch_id: String,
    pub missing_manifest: bool,
    pub durable: bool,
    pub missing_fragments: Vec<ItemMissingFragment>,
    pub missing_dependencies: Vec<String>,
    /// Required prefixes not yet applied. Missing counters are not represented as successful application.
    pub missing_version: ItemVersion,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ItemPendingPage {
    pub entries: Vec<ItemPendingOperation>,
    pub through: String,
    pub has_more: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ItemAppliedChange {
    pub sequence: u64,
    pub batch_id: String,
    /// A bounded invalidation hint; callers reread committed SQL DTOs.
    pub doc_ids: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ItemChangePage {
    pub state: ItemSpaceState,
    pub through: u64,
    pub has_more: bool,
    pub entries: Vec<ItemAppliedChange>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ItemCacheStats {
    pub resident_docs: usize,
    pub resident_encoded_bytes: usize,
    pub peak_docs: usize,
    pub peak_encoded_bytes: usize,
    pub candidate_peak_docs: usize,
    pub candidate_peak_encoded_bytes: usize,
    pub hits: u64,
    pub imports: u64,
    pub projected_items: u64,
    pub projected_edges: u64,
}
