//! Dynamic metadata graph, typed property filters, and declarative schema definitions.
use serde::{Deserialize, Serialize};

pub const DIRECTORY_TYPE: &str = "weft:directory";
pub const DIRECTORY_RELATION: &str = "weft:directory_entry";
pub const TYPE_SCHEMA_TYPE: &str = "weft:schema:type";
pub const PROPERTY_SCHEMA_TYPE: &str = "weft:schema:property";
pub const RELATION_SCHEMA_TYPE: &str = "weft:schema:relation";
pub const SCHEMA_DEFINITION_PROPERTY: &str = "definition";

/// Json recursively creates maps/lists; Atomic replaces a lossless JSON register.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum ItemPropertyValue {
    Json(serde_json::Value),
    Atomic(serde_json::Value),
    Text(String),
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ItemPropertyPathSegment {
    Key(String),
    Index(u32),
}
pub type ItemPropertyPath = Vec<ItemPropertyPathSegment>;
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum ItemPropertyMutation {
    MapSet {
        path: ItemPropertyPath,
        key: String,
        value: ItemPropertyValue,
    },
    MapDelete {
        path: ItemPropertyPath,
        key: String,
    },
    ListInsert {
        path: ItemPropertyPath,
        index: u32,
        values: Vec<ItemPropertyValue>,
    },
    ListDelete {
        path: ItemPropertyPath,
        index: u32,
        len: u32,
    },
    TextInsert {
        path: ItemPropertyPath,
        index: u32,
        text: String,
    },
    TextDelete {
        path: ItemPropertyPath,
        index: u32,
        len: u32,
    },
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum ItemScalar {
    Null,
    Bool(bool),
    Integer(i64),
    Unsigned(u64),
    Float(f64),
    String(String),
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ItemPropertyOperator {
    Eq,
    Lt,
    Lte,
    Gt,
    Gte,
}
/// Object-key path; array scalar members share their array's path.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ItemPropertyFilter {
    pub path: Vec<String>,
    pub operator: ItemPropertyOperator,
    pub value: ItemScalar,
}
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ItemFilter {
    pub types: Vec<String>,
    pub properties: Vec<ItemPropertyFilter>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ItemQueryScope {
    All,
    Roots {
        relation: String,
    },
    Children {
        parent: String,
        relation: String,
    },
    Parents {
        child: String,
        relation: String,
    },
    Reachable {
        root: String,
        relation: String,
        direction: ItemRelationDirection,
        depth: ItemQueryDepth,
        include_self: bool,
    },
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ItemRelationDirection {
    Outgoing,
    Incoming,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ItemQueryDepth {
    UpTo { hops: u32 },
    All,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ItemRelationMatch {
    Any,
    All,
    None,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ItemSortDirection {
    Asc,
    Desc,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ItemRelationFilter {
    pub relation: String,
    pub direction: ItemRelationDirection,
    pub targets: Vec<String>,
    pub mode: ItemRelationMatch,
    pub edge_predicate: ItemEdgePredicate,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ItemQueryOrder {
    Title {
        direction: ItemSortDirection,
    },
    Time {
        path: Vec<String>,
        direction: ItemSortDirection,
    },
    Shuffle {
        seed: u64,
    },
}
/// Presence is independent of value indexing and includes empty containers.
/// Null is an explicit ItemScalar::Null filter; application unknown markers
/// are explicit scalar values, never inferred from absence or null.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ItemPropertyState {
    Present,
    Missing,
}

/// Boolean conditions on a single assertion, never on separate parallel edges.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ItemEdgePredicate {
    And {
        predicates: Vec<Self>,
    },
    Or {
        predicates: Vec<Self>,
    },
    Not {
        predicate: Box<Self>,
    },
    Filter {
        filter: ItemFilter,
    },
    PropertyState {
        property: String,
        state: ItemPropertyState,
    },
}
impl Default for ItemEdgePredicate {
    fn default() -> Self {
        Self::And { predicates: vec![] }
    }
}
impl From<ItemFilter> for ItemEdgePredicate {
    fn from(filter: ItemFilter) -> Self {
        Self::Filter { filter }
    }
}

/// Bounded declarative matching, compiled directly into the production SQL.
/// And([]) is true, Or([]) and Ids([]) are false. Not is a set complement.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ItemPredicate {
    And {
        predicates: Vec<Self>,
    },
    Or {
        predicates: Vec<Self>,
    },
    Not {
        predicate: Box<Self>,
    },
    Filter {
        filter: ItemFilter,
    },
    Ids {
        ids: Vec<String>,
    },
    /// Binary title equality or a literal UTF-8 byte prefix. This uses the
    /// existing title_sort index; it is not a wildcard or locale search.
    Title {
        value: String,
        prefix: bool,
    },
    /// Exact lowercase 64-digit file hash, or a literal 1..=64 digit prefix.
    /// Missing hashes do not match; their negation includes missing hashes.
    FileHash {
        value: String,
        prefix: bool,
    },
    /// Binary match on the final '/' component of an indexed string property.
    /// Values retain their raw UTF-8 bytes, including normalization and escapes.
    /// NUL and '/' are invalid in the requested leaf; prefixes are nonempty.
    /// Stored strings containing NUL are excluded from matching.
    PathLeaf {
        path: Vec<String>,
        value: String,
        prefix: bool,
    },
    PropertyState {
        property: String,
        state: ItemPropertyState,
    },
    /// Node membership only, without inheriting ordering or assertion identity.
    Scope {
        scope: ItemQueryScope,
    },
    /// The selected assertion in a top-level Children/Parents result.
    /// Invalid in node scopes or inside an Exists target predicate.
    ScopeEdge {
        predicate: ItemEdgePredicate,
    },
    /// ANY/ALL/NONE over a bounded explicit target set.
    Relation {
        filter: ItemRelationFilter,
    },
    /// One explicit relation step; every edge and endpoint must be alive.
    Exists {
        relation: String,
        direction: ItemRelationDirection,
        edge_predicate: ItemEdgePredicate,
        target_predicate: Box<Self>,
    },
}
impl Default for ItemPredicate {
    fn default() -> Self {
        Self::And { predicates: vec![] }
    }
}
impl From<ItemFilter> for ItemPredicate {
    fn from(filter: ItemFilter) -> Self {
        Self::Filter { filter }
    }
}
impl From<ItemRelationFilter> for ItemPredicate {
    fn from(filter: ItemRelationFilter) -> Self {
        Self::Relation { filter }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ItemQuery {
    pub scope: ItemQueryScope,
    pub predicate: ItemPredicate,
    /// Empty means scope default; otherwise up to four distinct ordered keys.
    /// Explicit keys currently apply to node scopes only.
    pub order: Vec<ItemQueryOrder>,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ItemSchemaValueType {
    Any,
    Null,
    Bool,
    Integer,
    Unsigned,
    Float,
    String,
    Object,
    Array,
    Ref,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ItemSchemaCardinality {
    One,
    Many,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ItemPropertyDefinition {
    pub name: String,
    pub value_index: bool,
    pub value_type: ItemSchemaValueType,
    pub cardinality: ItemSchemaCardinality,
    pub ref_types: Vec<String>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ItemRelationDefinition {
    pub name: String,
    pub source_types: Vec<String>,
    pub target_types: Vec<String>,
    pub cardinality: ItemSchemaCardinality,
}

/// Semantic conflicts after concurrent replication do not corrupt or reject CRDT history.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ItemSchemaIssueCode {
    MissingDefinition,
    DuplicateDefinition,
    InvalidDefinition,
    ValueType,
    Cardinality,
    MissingReference,
    ReferenceTypes,
    SourceTypes,
    TargetTypes,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "id", rename_all = "snake_case")]
pub enum ItemGraphRef {
    Item(String),
    Edge(String),
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ItemSchemaIssue {
    pub subject: ItemGraphRef,
    pub schema_id: String,
    pub code: ItemSchemaIssueCode,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ItemSchemaIssueList {
    pub entries: Vec<ItemSchemaIssue>,
    pub through: String,
    pub has_more: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ItemTypeDefinition {
    pub name: String,
}
