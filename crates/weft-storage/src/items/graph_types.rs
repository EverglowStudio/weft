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
    pub edge_filter: ItemFilter,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ItemQueryOrder {
    ScopeDefault,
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
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ItemQuery {
    pub scope: ItemQueryScope,
    pub filter: ItemFilter,
    pub edge_filter: ItemFilter,
    pub relations: Vec<ItemRelationFilter>,
    pub order: ItemQueryOrder,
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
