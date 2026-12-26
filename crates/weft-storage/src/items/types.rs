//! The serialized Item storage contract. Public identities are canonical UUID strings.
use super::ItemPropertyMutation;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub const MAX_ITEM_PAGE: u32 = 128;
pub const MAX_ITEM_MUTATIONS: usize = 1024;
pub const MAX_ITEM_PAGE_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_ITEM_IMPORT_BATCHES: usize = 64;
pub const MAX_ITEM_TITLE_BYTES: usize = 1024;
pub const MAX_ITEM_BODY_BYTES: usize = 4 * 1024 * 1024;
pub(super) const MAX_ITEM_TYPES: usize = 64;
pub const MAX_ITEM_PROPERTIES_BYTES: usize = 16 * 1024;
/// File sizes and durable progress must fit SQL's signed 64-bit integer columns.
/// This is a representation bound, not a product quota or a tested filesystem capacity.
pub const MAX_ITEM_FILE_BYTES: u64 = i64::MAX as u64;
pub const MAX_SPACE_PEERS: usize = 1024;
// One independent installation per definition, retained in the causal history.
const MAX_SCHEMA_WRITERS: usize = 1024;
pub(super) const SCHEMA_WRITER_BIT: u64 = 1 << 63;
pub const MAX_ITEM_CACHE_DOCS: usize = 40;
pub const MAX_ITEM_CACHE_BYTES: usize = 64 * 1024 * 1024;
/// Recovery discovery fails with Capacity rather than silently omitting selected scopes.
pub const MAX_SELECTED_ITEM_SPACES: usize = 256;

pub type ItemProperties = BTreeMap<String, serde_json::Value>;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct ItemSpaceKey {
    pub app_id: String,
    pub workspace_id: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ItemContentKind {
    Metadata,
    Text,
    Structured,
    File,
}

impl ItemContentKind {
    pub fn has_body(self) -> bool {
        matches!(self, Self::Text | Self::Structured)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ItemFile {
    pub hash: String,
    pub size: u64,
    pub media_type: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ItemPeerVersion {
    pub peer_id: u64,
    pub counter: u32,
}
pub type ItemVersion = Vec<ItemPeerVersion>;

/// Organization prefixes are sorted by peer, with single-use declarations last.
/// A reference alone never advances a prefix. Admission checks the writer's manifest.
pub fn valid_space_version(version: &[ItemPeerVersion]) -> bool {
    if version.len() > MAX_SPACE_PEERS + MAX_SCHEMA_WRITERS {
        return false;
    }
    let ordinary = version.partition_point(|v| v.peer_id < SCHEMA_WRITER_BIT);
    ordinary <= MAX_SPACE_PEERS
        && version.len() - ordinary <= MAX_SCHEMA_WRITERS
        && version[ordinary..]
            .iter()
            .all(|v| v.counter == 1 && v.peer_id != u64::MAX)
        && valid_prefixes(version)
}

pub(super) fn valid_prefixes(version: &[ItemPeerVersion]) -> bool {
    version
        .iter()
        .all(|v| (1..=i32::MAX as u32).contains(&v.counter))
        && version.windows(2).all(|v| v[0].peer_id < v[1].peer_id)
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ItemSpaceState {
    pub key: ItemSpaceKey,
    /// This database's journal incarnation, not a replicated workspace identity.
    pub epoch: String,
    pub peer_id: u64,
    /// Local durable update sequence, not a causal version or remote cursor.
    pub head: u64,
    /// Application publication sequence; pending operations get a new position when they apply.
    pub change_head: u64,
    pub applied_version: ItemVersion,
    pub pending: u32,
    pub item_count: u64,
    /// Alive Entry records, including entries hidden by a deleted canonical endpoint.
    pub edge_count: u64,
}

/// A bounded listing row: never contains body or arbitrary properties.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ItemSummary {
    pub id: String,
    pub kind: ItemContentKind,
    pub types: Vec<String>,
    pub title: String,
    pub file: Option<ItemFile>,
    pub alive: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Item {
    pub summary: ItemSummary,
    pub properties: ItemProperties,
    pub body_ref: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ItemEdge {
    pub id: String,
    pub parent: String,
    pub child: String,
    pub relation: String,
    pub types: Vec<String>,
    pub name: String,
    /// Canonical hexadecimal fractional position within this parent's outgoing edges.
    pub position: String,
    pub alive: bool,
    pub visible: bool,
    pub properties: ItemProperties,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ItemEntry {
    pub item: ItemSummary,
    /// None only for the root listing (visible items without incoming visible edges).
    pub edge: Option<ItemEdge>,
}

/// A live identity at the inclusive start of a children window, never a saved position.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ItemChildrenAnchor {
    Root { item_id: String },
    Entry { parent_id: String, entry_id: String },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ItemList {
    pub entries: Vec<ItemEntry>,
    /// An opaque live keyset cursor scoped to this exact space, direction, and parent/child.
    /// Children include the last position and immutable ID. Restart after a watch change:
    /// concurrent reorders can move entries across an already-consumed page boundary.
    pub through: String,
    pub has_more: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ItemRef {
    Id(String),
    /// Refers to an earlier Create operation in this same atomic batch.
    Temp(String),
}

/// A visible gap in one parent's outgoing sequence. Anchors are evaluated only locally.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ItemOrderTarget {
    Start,
    End,
    Before { edge_id: String },
    After { edge_id: String },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum ItemMutation {
    /// A leading command option. Create and Link initialize the named top-level
    /// properties as atomic registers. Other properties keep their editable trees.
    InitialAtomicProperties {
        keys: std::collections::BTreeSet<String>,
    },
    Create {
        temp_id: String,
        kind: ItemContentKind,
        types: Vec<String>,
        title: String,
        properties: ItemProperties,
        file: Option<ItemFile>,
    },
    AddType {
        item: ItemRef,
        type_id: String,
    },
    RemoveType {
        item: ItemRef,
        type_id: String,
    },
    EditProperties {
        item: ItemRef,
        mutations: Vec<ItemPropertyMutation>,
    },
    EditEdgeProperties {
        edge_id: String,
        mutations: Vec<ItemPropertyMutation>,
    },
    AddEdgeType {
        edge_id: String,
        type_id: String,
    },
    RemoveEdgeType {
        edge_id: String,
        type_id: String,
    },
    SetTitle {
        item: ItemRef,
        title: String,
    },
    SetProperty {
        item: ItemRef,
        key: String,
        #[serde(with = "property_value")]
        value: Option<serde_json::Value>,
    },
    SetFile {
        item: ItemRef,
        file: ItemFile,
    },
    Delete {
        item: ItemRef,
    },
    Restore {
        item: ItemRef,
    },
    /// A trusted owner can hide an Item independently of ordinary Delete/Restore.
    /// Only the transactional storage API admits these named tags.
    SetManagedItemHidden {
        item: ItemRef,
        tag: String,
        hidden: bool,
    },
    Link {
        temp_id: String,
        parent: ItemRef,
        child: ItemRef,
        relation: String,
        types: Vec<String>,
        name: String,
        properties: ItemProperties,
        order: ItemOrderTarget,
    },
    SetEdgeName {
        edge_id: String,
        name: String,
    },
    MoveEdge {
        edge_id: String,
        parent: ItemRef,
        order: ItemOrderTarget,
    },
    ReorderEdge {
        edge_id: String,
        order: ItemOrderTarget,
    },
    Unlink {
        edge_id: String,
    },
    RestoreEdge {
        edge_id: String,
    },
    /// Entry counterpart of SetManagedItemHidden.
    SetManagedEdgeHidden {
        edge_id: String,
        tag: String,
        hidden: bool,
    },
}

// Option<Value> alone serializes both removal and setting JSON null as null. Keep the Rust
// API while giving commands one unambiguous representation for transport and receipt digests.
mod property_value {
    use serde::{Deserialize, Deserializer, Serializer, ser::SerializeMap};
    use serde_json::Value;

    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct SetValue {
        value: Value,
    }

    pub(super) fn serialize<S: Serializer>(
        value: &Option<Value>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        match value {
            Some(value) => {
                let mut object = serializer.serialize_map(Some(1))?;
                object.serialize_entry("value", value)?;
                object.end()
            }
            None => serializer.serialize_none(),
        }
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<Value>, D::Error> {
        Ok(Option::<SetValue>::deserialize(deserializer)?.map(|set| set.value))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ItemBatchReceipt {
    pub durable: bool,
    pub applied: bool,
    pub duplicate: bool,
    pub batch_id: String,
    pub sequence: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ItemMutationResult {
    pub state: ItemSpaceState,
    pub receipt: ItemBatchReceipt,
    pub created_items: BTreeMap<String, String>,
    pub created_edges: BTreeMap<String, String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ItemImportResult {
    pub state: ItemSpaceState,
    pub receipts: Vec<ItemBatchReceipt>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ItemBatch {
    pub sequence: u64,
    pub batch_id: String,
    pub manifest: super::ItemManifest,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ItemRawPage {
    pub state: ItemSpaceState,
    pub through: u64,
    pub has_more: bool,
    pub entries: Vec<ItemBatch>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LocalFileStatus {
    Missing,
    Downloading,
    Ready,
    Failed,
}

/// This node's facts only. The caller must verify CAS bytes before publishing Ready.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LocalFileState {
    pub item_id: String,
    pub hash: String,
    pub source_pairing_id: Option<String>,
    pub selected: bool,
    pub status: LocalFileStatus,
    pub verified_bytes: u64,
}

/// A verified observation of one content revision. It cannot change the node's file choice.
/// The caller must verify CAS bytes before supplying Ready.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LocalFileFact {
    pub hash: String,
    pub size: u64,
    pub status: LocalFileStatus,
    pub verified_bytes: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LocalFileList {
    pub entries: Vec<LocalFileState>,
    pub through: String,
    pub has_more: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
pub enum ItemError {
    #[error("invalid item identity or space key")]
    InvalidKey,
    #[error("invalid item mutation or metadata")]
    InvalidMutation,
    #[error("invalid causal version")]
    InvalidVersion,
    #[error("invalid update batch")]
    InvalidBatch,
    #[error("invalid query cursor or limit")]
    InvalidPage,
    #[error("item or edge not found")]
    NotFound,
    #[error("command or batch identity conflicts with existing content")]
    Conflict,
    #[error("item body is not initialized")]
    BodyNotReady,
    #[error("item version changed")]
    StaleVersion,
    #[error("item storage capacity reached")]
    Capacity,
    #[error("item storage schema or projection is inconsistent")]
    Schema,
    #[error("database writer epoch is fenced")]
    Fenced,
    #[error("metadata schema constraint violated")]
    SchemaViolation,
    #[error("metadata property has no enabled value index")]
    PropertyNotIndexed { property: String },
    #[error("item space projections require rebuild")]
    RebuildRequired,
    #[error("CRDT operation failed")]
    Crdt,
    #[error("database operation failed")]
    Database(#[from] crate::DatabaseError),
}

pub type ItemResult<T> = Result<T, ItemError>;

impl From<sea_orm::DbErr> for ItemError {
    fn from(error: sea_orm::DbErr) -> Self {
        Self::Database(error.into())
    }
}

/// One independently versioned body, owned by its canonical graph Item identity.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct ItemBodyKey {
    pub space: ItemSpaceKey,
    pub item_id: String,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ItemBodyAvailability {
    NotLoaded,
    AwaitingInitialization,
    Ready,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ItemBodyState {
    pub key: ItemBodyKey,
    pub peer_id: Option<u64>,
    pub head: u64,
    pub applied_version: ItemVersion,
    pub pending: u32,
    pub availability: ItemBodyAvailability,
    pub selected: bool,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ItemBodySnapshot {
    pub state: ItemBodyState,
    /// Plain text. Ready bodies have exactly one of text and structured.
    pub text: Option<String>,
    /// Structured content, rooted at a Map. SQL/JSON are projections of Loro containers.
    pub structured: Option<ItemBodyValue>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ItemBodyMutationResult {
    pub snapshot: ItemBodySnapshot,
    pub receipt: ItemBatchReceipt,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ItemBodyImport {
    pub key: ItemBodyKey,
    pub schema_version: u32,
    pub batch_id: String,
    pub bytes: Vec<u8>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ItemBodyBatch {
    pub key: ItemBodyKey,
    pub schema_version: u32,
    pub sequence: u64,
    pub batch_id: String,
    pub bytes: Vec<u8>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ItemBodyImportResult {
    pub state: ItemBodyState,
    pub receipts: Vec<ItemBatchReceipt>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ItemBodyRawPage {
    pub state: ItemBodyState,
    pub through: u64,
    pub entries: Vec<ItemBodyBatch>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ItemBodyList {
    pub entries: Vec<ItemBodyState>,
    pub through: String,
    pub has_more: bool,
}
/// Header discovery never includes a projection, checkpoint or raw update.
pub const MAX_ITEM_BODY_HEADS: u32 = 128;
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ItemBodyStates {
    /// Same order and cardinality as the requested IDs, including NotLoaded entries.
    pub entries: Vec<ItemBodyState>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ItemBodyChangeCursor {
    pub epoch: String,
    pub position: u64,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ItemBodyChanges {
    pub entries: Vec<ItemBodyState>,
    pub through: ItemBodyChangeCursor,
    pub has_more: bool,
    /// A replaced/rewound source requires reconciliation from its current index.
    pub reset: bool,
}

/// One alive graph Item carrying a replicated body (`body_ref IS NOT NULL`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ItemBodyCandidate {
    pub item_id: String,
    pub kind: ItemContentKind,
    pub selected: bool,
    pub availability: ItemBodyAvailability,
    pub pending: u32,
}

/// One keyset-paginated page of alive items with a replicated body.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ItemBodyCandidatePage {
    pub entries: Vec<ItemBodyCandidate>,
    pub through: Option<String>,
    pub has_more: bool,
}

/// One keyset-paginated window of selected `weft_item_body_state` rows filtered
/// to those whose owning graph item is deleted or no longer carries a body.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ItemBodyStalePage {
    /// Stale selected item IDs found within this scanned window (may be empty
    /// even when `has_more` is true if all selected rows in this window are alive).
    pub item_ids: Vec<String>,
    /// Last scanned selected item ID in this window; pass as `after_item_id`
    /// while `has_more` is true.
    pub through: Option<String>,
    pub has_more: bool,
}

/// Eligibility predicate rechecked inside `Store::item_body_select_batch` under
/// the Item-space and item row locks before mutating `weft_item_body_state.selected`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ItemBodyBatchSelection {
    /// Select alive items carrying a replicated body (`body_ref IS NOT NULL`).
    /// When `semantic_types` is `Some`, each item must currently carry at least
    /// one listed type inside the transaction. When `skip_ineligible` is true,
    /// items that no longer match (deleted, non-body, or missing type) are skipped.
    Select {
        semantic_types: Option<Vec<String>>,
        skip_ineligible: bool,
    },
    /// Unselect bodies. When `only_if_stale` is true, an item is unselected only
    /// if its owning graph item is currently missing, deleted (`!alive`), or no
    /// longer carries a body inside the transaction.
    Unselect { only_if_stale: bool },
}

/// Consistent graph + body sync readiness snapshot for one Item space.
/// Tracks graph head, body applied-version digest, and pending counts distinctly.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ItemBodySyncReadiness {
    pub space: ItemSpaceKey,
    pub graph_epoch: String,
    pub graph_head: u64,
    pub graph_change_head: u64,
    pub graph_pending: u32,
    pub graph_applied_version: ItemVersion,
    pub body_change_cursor: ItemBodyChangeCursor,
    /// Deterministic blake3 digest over sorted `(item_id, applied_version)` of
    /// all alive eligible bodies in this scope. Converged peers match identically.
    pub body_applied_version_digest: String,
    pub total_alive_bodies: u64,
    pub selected_bodies: u64,
    pub ready_bodies: u64,
    pub unselected_bodies: u64,
    pub pending_bodies: u64,
    pub deleted_selected_bodies: u64,
}

impl ItemBodySyncReadiness {
    /// True when the graph has no pending batches and every alive eligible item
    /// with a body is selected, initialized (`Ready`), and has zero pending body
    /// batches (with no stale deleted bodies still selected).
    pub fn is_ready(&self) -> bool {
        self.graph_pending == 0
            && self.unselected_bodies == 0
            && self.pending_bodies == 0
            && self.deleted_selected_bodies == 0
            && self.ready_bodies == self.total_alive_bodies
    }
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ItemSnapshot {
    pub item: Item,
    pub state: ItemSpaceState,
}

pub const ITEM_BODY_SCHEMA_VERSION: u32 = 2;
pub const MAX_ITEM_BODY_BATCH_BYTES: usize = 2 * 1024 * 1024;
pub const MAX_ITEM_BODY_PAGE_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_ITEM_BODY_HISTORY_BYTES: usize = 64 * 1024 * 1024;
pub const MAX_ITEM_BODY_BATCHES: usize = 4096;
pub const MAX_ITEM_BODY_PEERS: usize = 256;
pub const MAX_ITEM_BODY_OPERATIONS: u64 = 32 * 1024 * 1024;
pub const MAX_ITEM_BODY_PROJECTION_BYTES: usize = 8 * 1024 * 1024;
pub const MAX_ITEM_BODY_DEPTH: usize = 16;
pub const MAX_ITEM_BODY_NODES: usize = 65_536;
pub const MAX_ITEM_BODY_MUTATIONS: usize = 256;

/// A restricted CRDT tree. Text is a LoroText, never an atomic JSON string.
/// MapSet replaces a field; mutate an existing path to preserve its container identity.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    content = "value",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum ItemBodyValue {
    Null,
    Bool(bool),
    Integer(i64),
    Text(String),
    Map(BTreeMap<String, ItemBodyValue>),
    List(Vec<ItemBodyValue>),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ItemBodyPathSegment {
    Key(String),
    Index(u32),
}
pub type ItemBodyPath = Vec<ItemBodyPathSegment>;

/// Paths resolve sequentially against the current candidate. Use an expected version
/// when indexes originate from an earlier snapshot. Replication carries concrete CRDT
/// operations, so indexes are never reinterpreted by another replica.
/// Text positions and lengths count Unicode scalar values, not bytes or UTF-16 units.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum ItemBodyMutation {
    MapSet {
        path: ItemBodyPath,
        key: String,
        value: ItemBodyValue,
    },
    MapDelete {
        path: ItemBodyPath,
        key: String,
    },
    ListInsert {
        path: ItemBodyPath,
        index: u32,
        values: Vec<ItemBodyValue>,
    },
    ListDelete {
        path: ItemBodyPath,
        index: u32,
        len: u32,
    },
    TextInsert {
        path: ItemBodyPath,
        index: u32,
        text: String,
    },
    TextDelete {
        path: ItemBodyPath,
        index: u32,
        len: u32,
    },
}

/// Proof of live workspace-scoped authorization for a CAS file hash.
///
/// Captures the space's projection epoch and every `(hash, revocation_epoch)` entry along
/// the verified lineage from the requested hash back to a live, non-derived Ready `File`
/// Item in that exact workspace.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileHashAuthorization {
    pub space_epoch: String,
    pub lineage: Vec<(String, u64)>,
}
