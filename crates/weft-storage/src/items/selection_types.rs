//! Bounded SQL selections shared by product groups and assertion views.
use super::*;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
#[expect(
    clippy::large_enum_variant,
    reason = "The public request and result types expose their payloads directly."
)]
pub enum ItemSelection {
    Query {
        query: ItemQuery,
    },
    Dated {
        selection: DateQuery,
        filter: DateMemberFilter,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ItemSelectionScope {
    pub selection: ItemSelection,
    /// AND constraints. Equal source paths share one assertion/owner witness.
    pub groups: Vec<ItemGroupConstraint>,
    /// Canonical predicates on the final unit, including exact lookup candidates.
    #[serde(default)]
    pub unit_predicate: ItemPredicate,
    pub generation: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ItemGroupSelector {
    Property {
        source: DateSourceSelector,
        path: Vec<String>,
    },
    Target {
        steps: Vec<DateRelationStep>,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ItemGroupKey {
    Scalar {
        value: ItemScalar,
    },
    Target {
        id: String,
    },
    /// No scalar at this exact path, or no matching source/target.
    /// Explicit null has its own Scalar group; empty containers have no scalar.
    Missing,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ItemGroupConstraint {
    pub selector: ItemGroupSelector,
    pub key: ItemGroupKey,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ItemGroupRequest {
    pub scope: ItemSelectionScope,
    pub selector: ItemGroupSelector,
    pub direction: ItemSortDirection,
    pub after: String,
    pub limit: u32,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ItemGroupPage {
    pub entries: Vec<ItemGroupKey>,
    pub through: String,
    pub has_more: bool,
    pub version: ItemReadVersion,
}

/// Exact EAV digest lookup. All colliding full values are returned together;
/// the caller must compare its complete normalized display name.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ItemGroupLookupRequest {
    pub scope: ItemSelectionScope,
    pub selector: ItemGroupSelector,
    pub value_kind: String,
    /// Lowercase, full 32-byte BLAKE3(value_data), encoded as 64 hex digits.
    pub value_hash: String,
    pub expected: ItemReadVersion,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ItemGroupLookupResult {
    pub entries: Vec<ItemGroupKey>,
    pub version: ItemReadVersion,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ItemFirstRelatedRequest {
    /// At most 128 IDs, including repetitions; output preserves this order.
    pub unit_ids: Vec<String>,
    /// Explicit predicates include role and any selected target identity.
    pub steps: Vec<DateRelationStep>,
    pub expected: ItemReadVersion,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ItemFirstRelated {
    pub unit_id: String,
    pub target: Option<ItemSummary>,
    pub edge_id: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ItemFirstRelatedPage {
    pub entries: Vec<ItemFirstRelated>,
    pub version: ItemReadVersion,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ItemSelectionDateGroupRequest {
    /// Must be Dated; predicates/groups apply to the final projected unit.
    pub scope: ItemSelectionScope,
    pub granularity: DateGranularity,
    pub parent: Option<DateGroupKey>,
    pub direction: ItemSortDirection,
    pub after: String,
    pub limit: u32,
    pub expected: ItemReadVersion,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ItemSelectionDateGroupPage {
    pub entries: Vec<DateGroupKey>,
    pub through: String,
    pub has_more: bool,
    pub version: ItemReadVersion,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ItemSelectionMemberRequest {
    pub scope: ItemSelectionScope,
    /// Canonical multi-key order over final unique units; empty means UUID.
    pub order: Vec<ItemQueryOrder>,
    pub after: String,
    pub limit: u32,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ItemSelectionMemberPage {
    pub entries: Vec<ItemSummary>,
    pub through: String,
    pub has_more: bool,
    pub version: ItemReadVersion,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ItemSelectionCountRequest {
    pub scope: ItemSelectionScope,
    pub mode: DateCountMode,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ItemAssertionOrder {
    /// Exact signed integer projection on the final edge, missing last.
    EdgeInteger {
        path: Vec<String>,
        direction: ItemSortDirection,
    },
    Title {
        direction: ItemSortDirection,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ItemAssertionIdentity {
    pub unit_id: String,
    pub edge_id: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ItemAssertionRequest {
    pub selection: ItemAssertionSelection,
    pub order: Vec<ItemAssertionOrder>,
    /// A point lookup is constrained by the entire selection and path in SQL.
    pub identity: Option<ItemAssertionIdentity>,
    pub after: String,
    pub limit: u32,
}

#[cfg(not(target_arch = "wasm32"))]
#[derive(Default)]
pub(crate) struct PinnedAssertions {
    pub(super) window: Option<PinnedAssertionWindow>,
    pub(super) days: Option<(String, PinnedDays)>,
}

#[cfg(not(target_arch = "wasm32"))]
pub(super) enum PinnedDays {
    First(DateGroupKey),
    Complete(Box<[UnitDate]>),
    Skipped,
}

#[cfg(not(target_arch = "wasm32"))]
pub(super) struct UnitDate {
    pub family: i32,
    pub time: i64,
    pub unit: i64,
}

#[cfg(not(target_arch = "wasm32"))]
pub(crate) struct PinnedAssertionWindow {
    pub(super) fingerprint: String,
    pub(super) through: String,
    pub(super) complete: bool,
    pub(super) rows: std::collections::VecDeque<AssertionKey>,
    pub(super) scan: Option<PinnedDayScan>,
}

#[cfg(not(target_arch = "wasm32"))]
pub(super) struct PinnedDayScan {
    pub through: i64,
    pub end: i64,
    pub capped: bool,
}

#[cfg(not(target_arch = "wasm32"))]
pub(super) struct AssertionKey {
    pub unit: [u8; 16],
    pub edge: [u8; 16],
    pub item: [u8; 16],
    pub priority: Option<i32>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ItemAssertion {
    pub unit_id: String,
    pub item: ItemSummary,
    pub edge: ItemEdge,
    pub field_used: Option<String>,
    pub family: Option<DateFamily>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ItemAssertionPage {
    pub entries: Vec<ItemAssertion>,
    pub through: String,
    pub has_more: bool,
    pub version: ItemReadVersion,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
#[expect(
    clippy::large_enum_variant,
    reason = "The public request and result types expose their payloads directly."
)]
pub enum ItemSelectionExplainRequest {
    Groups { request: ItemGroupRequest },
    Members { request: ItemSelectionMemberRequest },
    Count { request: ItemSelectionCountRequest },
    Assertions { request: ItemAssertionRequest },
}

/// One exact pair relation shared by every assertion read.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ItemAssertionSelection {
    pub scope: ItemSelectionScope,
    pub steps: Vec<DateRelationStep>,
    pub groups: Vec<ItemGroupConstraint>,
    pub dates: Option<ItemAssertionDates>,
    pub expected: ItemReadVersion,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ItemAssertionDates {
    pub fields: Vec<DateField>,
    pub reduce: DateSourceReduce,
    pub constraints: Vec<DateConstraint>,
    pub group_tz: DateTimeZone,
    pub filter: DateMemberFilter,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ItemAssertionCountRequest {
    pub selection: ItemAssertionSelection,
    pub mode: DateCountMode,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ItemAssertionGroupRequest {
    pub selection: ItemAssertionSelection,
    pub selector: ItemGroupSelector,
    pub direction: ItemSortDirection,
    pub after: String,
    pub limit: u32,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ItemAssertionGroupLookupRequest {
    pub selection: ItemAssertionSelection,
    pub selector: ItemGroupSelector,
    pub value_kind: String,
    pub value_hash: String,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ItemAssertionDateGroupRequest {
    pub selection: ItemAssertionSelection,
    pub granularity: DateGranularity,
    pub parent: Option<DateGroupKey>,
    pub direction: ItemSortDirection,
    pub after: String,
    pub limit: u32,
}
