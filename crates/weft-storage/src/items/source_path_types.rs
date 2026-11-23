//! Shared source namespaces and source-owned file occurrences.
use super::*;
use serde::{Deserialize, Serialize};

pub const MAX_ITEM_SOURCE_PATH_DEPTH: usize = 256;

/// A canonical namespace Item, followed by literal UTF-8 path components.
/// An empty component list denotes that namespace's root.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ItemSourcePathPosition {
    pub namespace_id: String,
    pub components: Vec<String>,
}

/// Preserve every proven source occurrence, including shared Path/File Items.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ItemSourceFileIdentity {
    pub namespace_id: String,
    pub source_id: String,
    pub path_id: String,
    /// The exact Path -> File edge, never a CAS hash or a display name.
    pub edge_id: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ItemSourceChildIdentity {
    Namespace {
        namespace_id: String,
    },
    Directory {
        position: ItemSourcePathPosition,
    },
    /// Return every directory whose complete raw component has this digest,
    /// under request.position. The caller verifies each complete display name.
    /// Requires limit = 128 and an empty after; overflow fails with Capacity.
    DirectoryHash {
        /// Full lowercase BLAKE3 of the raw component's UTF-8 bytes.
        value_hash: String,
        /// Indexed String/Many property on the same Source. Its members are
        /// raw directory components, excluding the file leaf; duplicates may
        /// be removed. Store each component, never all ancestor prefixes, so
        /// total member bytes remain linear in the complete relative path.
        component_path: Vec<String>,
    },
    /// Return complete raw directory components beginning with these UTF-8
    /// bytes at request.position. Namespace candidates drive this residual
    /// match; the property index does not provide a global prefix seek.
    /// Requires limit = 128 and an empty after; overflow fails with Capacity.
    DirectoryPrefix {
        value_prefix: String,
        /// The same indexed String/Many directory-member property as Hash.
        component_path: Vec<String>,
    },
    File {
        identity: ItemSourceFileIdentity,
    },
    /// Return every qualified File occurrence directly under request.position.
    /// Predicates belong to the exact Source and bound File of each occurrence.
    /// Requires limit = 128 and an empty after; overflow fails with Capacity.
    Files {
        source_predicate: ItemPredicate,
        file_predicate: ItemPredicate,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ItemSourceChildrenRequest {
    pub scope: ItemSelectionScope,
    /// An explicit, bounded traversal from selected units to Source Items.
    pub source_steps: Vec<DateRelationStep>,
    /// All three relations are outgoing: Source -> namespace, Source -> Path,
    /// and Path -> File. No product/provider relation names are implicit.
    pub namespace_relation: String,
    pub path_relation: String,
    pub file_relation: String,
    /// An indexed String/One property on that same Source, containing the
    /// complete relative path. Separators are literal '/' bytes.
    pub path: Vec<String>,
    /// None lists namespaces; Some lists exactly this directory's children.
    pub position: Option<ItemSourcePathPosition>,
    /// Exact lookup uses the same witness, parent and selection as paging.
    pub identity: Option<ItemSourceChildIdentity>,
    pub after: String,
    pub limit: u32,
    pub expected: ItemReadVersion,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
#[expect(
    clippy::large_enum_variant,
    reason = "The public request and result types expose their payloads directly."
)]
pub enum ItemSourceChild {
    Namespace {
        item: ItemSummary,
    },
    Directory {
        position: ItemSourcePathPosition,
    },
    File {
        identity: ItemSourceFileIdentity,
        /// The complete final component; storage never normalizes or truncates it.
        component: String,
        item: ItemSummary,
        edge: ItemEdge,
    },
}

/// Source properties can be batch-read using File.identity.source_id and this
/// version (and the same ItemReadPoint for local retained consumers).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ItemSourceChildrenPage {
    pub entries: Vec<ItemSourceChild>,
    pub through: String,
    pub has_more: bool,
    pub version: ItemReadVersion,
}
