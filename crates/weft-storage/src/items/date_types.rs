//! Date views select explicit indexed facts and stable Item units.
use super::*;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DateRelationStep {
    pub relation: String,
    pub direction: ItemRelationDirection,
    pub edge_predicate: ItemEdgePredicate,
    pub target_predicate: ItemPredicate,
}

/// Unit selection is a SQL relation, never an application-side list of IDs.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum DateUnitSelector {
    Identity,
    RelationPath {
        steps: Vec<DateRelationStep>,
    },
    Ref {
        path: Vec<String>,
        target_predicate: ItemPredicate,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DateSourceOwner {
    Edge,
    Target,
}

/// The owner is proven by the selected assertion, never by a neighboring edge.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AssertionOwner {
    AnchorItem,
    /// Item before the terminal traversal (respecting its direction).
    TerminalSourceItem,
    /// Item reached by the terminal traversal.
    TerminalTargetItem,
    TerminalEdge,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AssertionItemAnchor {
    AnchorItem,
    /// Item before the terminal traversal (respecting its direction).
    TerminalSourceItem,
    /// Item reached by the terminal traversal.
    TerminalTargetItem,
}

/// Paths start at the selected unit; the last assertion owns the date or
/// explicitly points at the Item that does. All step predicates remain joined.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum DateSourceSelector {
    Unit,
    AssertionOwner {
        owner: AssertionOwner,
    },
    AssertionRelated {
        from: AssertionItemAnchor,
        steps: Vec<DateRelationStep>,
        owner: DateSourceOwner,
    },
    Related {
        steps: Vec<DateRelationStep>,
        owner: DateSourceOwner,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DateField {
    pub name: String,
    /// The proven owner of this field, relative to each selected unit.
    pub source: DateSourceSelector,
    pub instant_path: Option<Vec<String>>,
    pub civil_path: Option<Vec<String>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DateSourceReduce {
    Earliest,
    Latest,
    AnyInRange,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum DateTimeZone {
    Named { name: String },
    Fixed { seconds: i32 },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DateQuery {
    /// Matching input only. Its order is validated, then discarded. Member
    /// requests carry their own order over the final selected units.
    pub query: ItemQuery,
    pub unit: DateUnitSelector,
    /// Ordered browse fallback after each field selects and reduces its own
    /// sources, preferring instant over civil within that field.
    pub fields: Vec<DateField>,
    pub reduce: DateSourceReduce,
    /// At most four AND constraints on final units, evaluated before browse
    /// fallback. Each constraint selects one field without borrowing a fallback.
    pub constraints: Vec<DateConstraint>,
    pub group_tz: DateTimeZone,
    /// Immutable view/configuration generation, captured by its Rust owner.
    pub generation: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DateGranularity {
    Year,
    Month,
    Day,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum DateGroupKey {
    Year { year: i16 },
    Month { year: i16, month: u8 },
    Day { year: i16, month: u8, day: u8 },
    Unknown,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DateGroupRequest {
    pub selection: DateQuery,
    pub granularity: DateGranularity,
    /// Year has no parent, Month requires Year, Day requires Month.
    pub parent: Option<DateGroupKey>,
    pub direction: ItemSortDirection,
    pub after: String,
    pub limit: u32,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DateGroupPage {
    pub entries: Vec<DateGroupKey>,
    pub through: String,
    /// Sparse windows may return an empty advancing page with has_more=true.
    pub has_more: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum DateMemberFilter {
    All,
    Group {
        key: DateGroupKey,
    },
    InstantRange {
        start_ms: i64,
        end_ms: i64,
    },
    CivilRange {
        start_day: i64,
        end_day: i64,
    },
    /// Half-open civil-date bounds, applied to civil facts directly and to
    /// instants in the selection's captured group_tz. Either side may be open
    /// over the supported date domain; both open or start >= end is invalid.
    /// This filter never matches unknown dates.
    CalendarRange {
        start_day: Option<i64>,
        end_day: Option<i64>,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DateConstraint {
    pub field: DateField,
    pub reduce: DateSourceReduce,
    pub filter: DateMemberFilter,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DateMemberRequest {
    pub selection: DateQuery,
    pub filter: DateMemberFilter,
    /// Applied to the final unique units, independently of the source query.
    /// Empty selects UUID order; Time paths belong to the selected unit Item.
    #[serde(default)]
    pub order: Vec<ItemQueryOrder>,
    pub after: String,
    pub limit: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DateFamily {
    Instant,
    Civil,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DateMember {
    pub item: ItemSummary,
    pub field_used: Option<String>,
    pub family: Option<DateFamily>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DateMemberPage {
    pub entries: Vec<DateMember>,
    pub through: String,
    pub has_more: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum DateCountMode {
    Exact,
    Threshold { threshold: u32 },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DateCountRequest {
    pub selection: DateQuery,
    pub filter: DateMemberFilter,
    pub mode: DateCountMode,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DateCount {
    pub value: u64,
    pub exact: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum DateExplainRequest {
    Groups { request: DateGroupRequest },
    Members { request: DateMemberRequest },
    Count { request: DateCountRequest },
}
