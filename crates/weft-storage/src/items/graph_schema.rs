//! Declarative schema Items and deterministic semantic-conflict projections.
//! Invalid CRDT structure is rejected; semantic conflicts from concurrency remain facts.
use super::{
    crdt,
    entities::{edge, item},
    query_source::{QuerySource, QueryTable},
    *,
};
use crate::{Store, repository::db};
use loro::LoroMap;
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseTransaction, EntityTrait, FromQueryResult,
    IntoActiveModel, QueryFilter, QueryOrder, QuerySelect, Schema,
    sea_query::{Alias, Cond, Expr, ExprTrait, Index, OnConflict, Order, Query, SelectStatement},
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

mod validation;
use validation::{IssueMode, owner_query, owner_rows, owner_table, validate_ids, validate_page};

const MAX_DEFINITIONS: usize = 1024;
#[derive(Default)]
pub(super) struct Changes {
    pub items: BTreeSet<String>,
    pub edges: BTreeSet<String>,
    pub endpoints: BTreeSet<String>,
    pub definitions: BTreeSet<(String, String)>,
    pub relation_sources: BTreeSet<(String, String)>,
}
mod definition {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "weft_item_definition")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub app_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub workspace_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub item_id: String,
        pub kind: String,
        pub name: String,
        pub active: bool,
        #[sea_orm(column_type = "Text")]
        pub definition: String,
        #[sea_orm(default_value = 0)]
        pub valid_from: i64,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}
mod issue {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "weft_item_schema_issue")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub app_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub workspace_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub owner_kind: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub owner_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub schema_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub code: String,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Registration {
    kind: String,
    name: String,
}

pub(super) async fn create_schema(tx: &DatabaseTransaction) -> ItemResult<()> {
    let schema = Schema::new(tx.get_database_backend());
    for table in [
        schema.create_table_from_entity(definition::Entity),
        schema.create_table_from_entity(issue::Entity),
    ] {
        db!(tx.execute(&table))?;
    }
    db!(tx.execute(
        &Index::create()
            .name("weft_item_definition_name")
            .table(definition::Entity)
            .col(definition::Column::AppId)
            .col(definition::Column::WorkspaceId)
            .col(definition::Column::Kind)
            .col(definition::Column::Name)
            .col(definition::Column::ItemId)
            .to_owned()
    ))?;
    Ok(())
}
pub(super) async fn validate_schema(conn: &impl ConnectionTrait) -> ItemResult<()> {
    db!(definition::Entity::find().limit(0).all(conn)).map_err(|_| ItemError::Schema)?;
    db!(issue::Entity::find().limit(0).all(conn)).map_err(|_| ItemError::Schema)?;
    Ok(())
}
pub(super) async fn clear(tx: &DatabaseTransaction, key: &ItemSpaceKey) -> ItemResult<()> {
    db!(definition::Entity::delete_many()
        .filter(definition::Column::AppId.eq(&key.app_id))
        .filter(definition::Column::WorkspaceId.eq(&key.workspace_id))
        .exec(tx))?;
    db!(issue::Entity::delete_many()
        .filter(issue::Column::AppId.eq(&key.app_id))
        .filter(issue::Column::WorkspaceId.eq(&key.workspace_id))
        .exec(tx))?;
    Ok(())
}
fn schema_kind(types: &[String]) -> ItemResult<Option<&'static str>> {
    let kinds: Vec<_> = [
        (TYPE_SCHEMA_TYPE, "type"),
        (PROPERTY_SCHEMA_TYPE, "property"),
        (RELATION_SCHEMA_TYPE, "relation"),
    ]
    .into_iter()
    .filter(|(name, _)| types.iter().any(|t| t == name))
    .map(|(_, kind)| kind)
    .collect();
    if kinds.len() > 1 {
        return Err(ItemError::SchemaViolation);
    }
    Ok(kinds.first().copied())
}
pub(super) fn initialize(
    meta: &LoroMap,
    kind: ItemContentKind,
    types: &[String],
    properties: &ItemProperties,
) -> ItemResult<()> {
    let Some(schema_kind) = schema_kind(types)? else {
        return Ok(());
    };
    if kind != ItemContentKind::Metadata {
        return Err(ItemError::SchemaViolation);
    }
    let value = properties
        .get(SCHEMA_DEFINITION_PROPERTY)
        .ok_or(ItemError::SchemaViolation)?;
    let name = value
        .get("name")
        .and_then(serde_json::Value::as_str)
        .ok_or(ItemError::SchemaViolation)?;
    if crdt::identifier(name)? != name
        || (schema_kind == "property" && name == SCHEMA_DEFINITION_PROPERTY)
    {
        return Err(ItemError::SchemaViolation);
    }
    let registration = Registration {
        kind: schema_kind.into(),
        name: name.into(),
    };
    meta.insert(
        "schema_registration",
        serde_json::to_string(&registration).map_err(|_| ItemError::Schema)?,
    )
    .map_err(|_| ItemError::Crdt)?;
    Ok(())
}

pub(super) async fn project_item(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    meta: &LoroMap,
    value: &Item,
    old: Option<&item::Model>,
    changes: &mut Changes,
    next: i64,
) -> ItemResult<()> {
    let id = &value.summary.id;
    changes.items.insert(id.clone());
    let types_json = serde_json::to_string(&value.summary.types).map_err(|_| ItemError::Schema)?;
    if old.is_none_or(|v| v.types != types_json || v.alive != value.summary.alive) {
        changes.endpoints.insert(id.clone());
    }
    let raw = crdt::scalar_string(meta, "schema_registration")?;
    let old_types: Vec<String> = old
        .map(|v| serde_json::from_str(&v.types).map_err(|_| ItemError::Schema))
        .transpose()?
        .unwrap_or_default();
    let prior_kind = schema_kind(&old_types)?;
    let kind = schema_kind(&value.summary.types)?;
    if raw.is_none() && kind.is_none() && prior_kind.is_none() {
        return Ok(());
    }
    let registration: Registration = serde_json::from_str(&raw.ok_or(ItemError::SchemaViolation)?)
        .map_err(|_| ItemError::Schema)?;
    if value.summary.kind != ItemContentKind::Metadata
        || kind != Some(registration.kind.as_str())
        || crdt::identifier(&registration.name)? != registration.name
        || (registration.kind == "property" && registration.name == SCHEMA_DEFINITION_PROPERTY)
    {
        return Err(ItemError::SchemaViolation);
    }
    let existing = db!(definition::Entity::find_by_id((
        key.app_id.clone(),
        key.workspace_id.clone(),
        id.clone()
    ))
    .one(tx))?;
    if let Some(existing) = &existing {
        if existing.kind != registration.kind || existing.name != registration.name {
            return Err(ItemError::Conflict);
        }
    } else if old.is_some() {
        return Err(ItemError::SchemaViolation);
    }
    let body = value
        .properties
        .get(SCHEMA_DEFINITION_PROPERTY)
        .cloned()
        .unwrap_or(serde_json::Value::Null);
    let model = definition::Model {
        app_id: key.app_id.clone(),
        workspace_id: key.workspace_id.clone(),
        item_id: id.clone(),
        kind: registration.kind,
        name: registration.name,
        active: value.summary.alive,
        definition: serde_json::to_string(&body).map_err(|_| ItemError::Schema)?,
        valid_from: next,
    };
    if existing
        .as_ref()
        .is_some_and(|old| old.active == model.active && old.definition == model.definition)
    {
        return Ok(());
    }
    changes
        .definitions
        .insert((model.kind.clone(), model.name.clone()));
    if existing.is_some() {
        retained_inputs::capture(
            tx,
            key,
            QueryTable::Definition,
            Cond::all().add(definition::Column::ItemId.eq(id)),
            next,
        )
        .await?;
    }
    db!(definition::Entity::insert(model.into_active_model())
        .on_conflict(
            OnConflict::columns([
                definition::Column::AppId,
                definition::Column::WorkspaceId,
                definition::Column::ItemId
            ])
            .update_columns([
                definition::Column::Active,
                definition::Column::Definition,
                definition::Column::ValidFrom,
            ])
            .to_owned()
        )
        .exec_without_returning(tx))?;
    Ok(())
}

enum Rule {
    Type,
    Property(ItemPropertyDefinition),
    Relation(ItemRelationDefinition),
}
struct Selected {
    id: String,
    active: bool,
    rule: Option<Rule>,
}
struct Registry {
    types: BTreeMap<String, Selected>,
    properties: BTreeMap<String, Selected>,
    relations: BTreeMap<String, Selected>,
    definition_issues: BTreeMap<String, BTreeSet<(String, ItemSchemaIssueCode)>>,
}
fn parse_rule(row: &definition::Model) -> Option<Rule> {
    if row.kind == "type" {
        let rule: ItemTypeDefinition = serde_json::from_str(&row.definition).ok()?;
        if rule.name != row.name {
            return None;
        }
        Some(Rule::Type)
    } else if row.kind == "property" {
        let mut rule: ItemPropertyDefinition = serde_json::from_str(&row.definition).ok()?;
        if rule.name != row.name
            || (rule.value_type != ItemSchemaValueType::Ref && !rule.ref_types.is_empty())
        {
            return None;
        }
        rule.ref_types = crdt::normalize_types(&rule.ref_types).ok()?;
        Some(Rule::Property(rule))
    } else if row.kind == "relation" {
        let mut rule: ItemRelationDefinition = serde_json::from_str(&row.definition).ok()?;
        if rule.name != row.name {
            return None;
        }
        rule.source_types = crdt::normalize_types(&rule.source_types).ok()?;
        rule.target_types = crdt::normalize_types(&rule.target_types).ok()?;
        Some(Rule::Relation(rule))
    } else {
        None
    }
}
async fn registry(tx: &impl ConnectionTrait, key: &ItemSpaceKey) -> ItemResult<Registry> {
    let rows = db!(definition::Entity::find()
        .filter(definition::Column::AppId.eq(&key.app_id))
        .filter(definition::Column::WorkspaceId.eq(&key.workspace_id))
        .order_by_asc(definition::Column::ItemId)
        .limit(MAX_DEFINITIONS as u64 + 1)
        .all(tx))?;
    registry_rows(rows)
}

async fn registry_at(
    conn: &impl ConnectionTrait,
    key: &ItemSpaceKey,
    input: &QuerySource,
) -> ItemResult<Registry> {
    let query = Query::select()
        .columns(
            QueryTable::Definition
                .columns()
                .iter()
                .map(|column| Alias::new(*column)),
        )
        .from(input.table(QueryTable::Definition))
        .and_where(Expr::col(Alias::new("app_id")).eq(&key.app_id))
        .and_where(Expr::col(Alias::new("workspace_id")).eq(&key.workspace_id))
        .order_by(Alias::new("item_id"), Order::Asc)
        .limit(MAX_DEFINITIONS as u64 + 1)
        .to_owned();
    let rows = db!(conn.query_all(&query))?
        .into_iter()
        .map(|row| definition::Model::from_query_result(&row, "").map_err(ItemError::from))
        .collect::<ItemResult<Vec<_>>>()?;
    registry_rows(rows)
}

fn registry_rows(rows: Vec<definition::Model>) -> ItemResult<Registry> {
    if rows.len() > MAX_DEFINITIONS {
        return Err(ItemError::Capacity);
    }
    let mut groups: BTreeMap<(String, String), Vec<definition::Model>> = BTreeMap::new();
    for row in rows {
        groups
            .entry((row.kind.clone(), row.name.clone()))
            .or_default()
            .push(row);
    }
    let mut result = Registry {
        types: BTreeMap::new(),
        properties: BTreeMap::new(),
        relations: BTreeMap::new(),
        definition_issues: BTreeMap::new(),
    };
    for ((kind, name), rows) in groups {
        let active: Vec<_> = rows.iter().filter(|r| r.active).collect();
        for row in &active {
            let issues = result
                .definition_issues
                .entry(row.item_id.clone())
                .or_default();
            if active.len() > 1 {
                issues.insert((
                    row.item_id.clone(),
                    ItemSchemaIssueCode::DuplicateDefinition,
                ));
            }
            if parse_rule(row).is_none() {
                issues.insert((row.item_id.clone(), ItemSchemaIssueCode::InvalidDefinition));
            }
        }
        let winner = active.first().copied().unwrap_or(&rows[0]);
        let selected = Selected {
            id: winner.item_id.clone(),
            active: !active.is_empty(),
            rule: parse_rule(winner),
        };
        if kind == "type" {
            result.types.insert(name, selected);
        } else if kind == "property" {
            result.properties.insert(name, selected);
        } else if kind == "relation" {
            result.relations.insert(name, selected);
        } else {
            return Err(ItemError::Schema);
        }
    }
    Ok(result)
}

fn indexed_properties(reg: &Registry) -> BTreeSet<String> {
    reg.properties
        .iter()
        .filter_map(|(name, selected)| {
            (selected.active
                && matches!(&selected.rule, Some(Rule::Property(rule)) if rule.value_index))
            .then(|| name.clone())
        })
        .collect()
}

pub(super) async fn value_indexes(
    conn: &impl ConnectionTrait,
    key: &ItemSpaceKey,
) -> ItemResult<BTreeSet<String>> {
    Ok(indexed_properties(&registry(conn, key).await?))
}

pub(super) async fn value_indexes_at(
    conn: &impl ConnectionTrait,
    key: &ItemSpaceKey,
    input: &QuerySource,
) -> ItemResult<BTreeSet<String>> {
    if input.retention_id().is_none() {
        return value_indexes(conn, key).await;
    }
    Ok(indexed_properties(&registry_at(conn, key, input).await?))
}

/// Unit selection through the Ref projection must name an active, indexed Ref
/// definition; arbitrary UUID-looking JSON strings are not a declared Ref.
pub(super) async fn require_ref_value_index(
    conn: &impl ConnectionTrait,
    key: &ItemSpaceKey,
    property: &str,
) -> ItemResult<()> {
    require_ref_definition(&registry(conn, key).await?, property)
}

pub(super) async fn require_ref_value_index_at(
    conn: &impl ConnectionTrait,
    key: &ItemSpaceKey,
    property: &str,
    input: &QuerySource,
) -> ItemResult<()> {
    if input.retention_id().is_none() {
        return require_ref_value_index(conn, key, property).await;
    }
    require_ref_definition(&registry_at(conn, key, input).await?, property)
}

fn require_ref_definition(reg: &Registry, property: &str) -> ItemResult<()> {
    match reg.properties.get(property) {
        Some(selected)
            if selected.active
                && matches!(&selected.rule,
            Some(Rule::Property(rule)) if rule.value_index && rule.value_type == ItemSchemaValueType::Ref) =>
        {
            Ok(())
        }
        _ => Err(ItemError::SchemaViolation),
    }
}

fn requested_value_indexes(query: &ItemQuery) -> BTreeSet<&str> {
    let mut requested = BTreeSet::new();
    super::graph_queries::predicates::indexes(&query.predicate, &mut requested);
    requested.extend(query.order.iter().filter_map(|order| match order {
        ItemQueryOrder::Time { path, .. } => path.first().map(String::as_str),
        _ => None,
    }));
    requested
}

fn require_indexed(requested: BTreeSet<&str>, indexed: BTreeSet<String>) -> ItemResult<()> {
    for property in requested {
        if !indexed.contains(property) {
            return Err(ItemError::PropertyNotIndexed {
                property: property.into(),
            });
        }
    }
    Ok(())
}

/// The caller uses the same read transaction for admission and the final SELECT.
pub(super) async fn require_value_indexes(
    conn: &impl ConnectionTrait,
    key: &ItemSpaceKey,
    query: &ItemQuery,
) -> ItemResult<()> {
    let requested = requested_value_indexes(query);
    if requested.is_empty() {
        return Ok(());
    }
    require_indexed(requested, value_indexes(conn, key).await?)
}

pub(super) async fn require_value_indexes_at(
    conn: &impl ConnectionTrait,
    key: &ItemSpaceKey,
    query: &ItemQuery,
    input: &QuerySource,
) -> ItemResult<()> {
    if input.retention_id().is_none() {
        return require_value_indexes(conn, key, query).await;
    }
    let requested = requested_value_indexes(query);
    if requested.is_empty() {
        return Ok(());
    }
    require_indexed(requested, value_indexes_at(conn, key, input).await?)
}
fn col(table: &str, name: &str) -> Expr {
    Expr::col((Alias::new(table), Alias::new(name)))
}
fn scope(query: &mut SelectStatement, table: &str, key: &ItemSpaceKey) {
    query
        .and_where(col(table, "app_id").eq(&key.app_id))
        .and_where(col(table, "workspace_id").eq(&key.workspace_id));
}
async fn one_target_users(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    target: &str,
    reg: &Registry,
    reject_new: bool,
) -> ItemResult<()> {
    for (relation, selected) in &reg.relations {
        if !matches!(&selected.rule, Some(Rule::Relation(rule)) if rule.cardinality == ItemSchemaCardinality::One)
        {
            continue;
        }
        let mut after = String::new();
        loop {
            // A target's visibility changes the count for its source's other
            // edges too. Page only those sources through the target index.
            let sources = db!(edge::Entity::find()
                .select_only()
                .column(edge::Column::ParentId)
                .distinct()
                .filter(edge::Column::AppId.eq(&key.app_id))
                .filter(edge::Column::WorkspaceId.eq(&key.workspace_id))
                .filter(edge::Column::ChildId.eq(target))
                .filter(edge::Column::Relation.eq(relation))
                .filter(edge::Column::Alive.eq(true))
                .filter(edge::Column::ParentId.gt(&after))
                .order_by_asc(edge::Column::ParentId)
                .limit(MAX_ITEM_PAGE as u64)
                .into_tuple::<String>()
                .all(tx))?;
            if sources.is_empty() {
                break;
            }
            for source in sources {
                relation_users(
                    tx,
                    key,
                    Some(relation),
                    Some(&source),
                    None,
                    reg,
                    reject_new,
                )
                .await?;
                after = source;
            }
        }
    }
    Ok(())
}
fn code_text(code: ItemSchemaIssueCode) -> ItemResult<String> {
    serde_json::to_value(code)
        .map_err(|_| ItemError::Schema)?
        .as_str()
        .map(str::to_owned)
        .ok_or(ItemError::Schema)
}
fn parse_code(code: &str) -> ItemResult<ItemSchemaIssueCode> {
    serde_json::from_value(serde_json::Value::String(code.into())).map_err(|_| ItemError::Schema)
}
async fn type_users(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    type_id: &str,
    reg: &Registry,
    reject_new: bool,
) -> ItemResult<()> {
    for kind in ["item", "edge"] {
        let mut after = String::new();
        loop {
            let mut q = Query::select();
            q.column((Alias::new("t"), Alias::new("owner_id")))
                .from_as(Alias::new("weft_item_type"), Alias::new("t"));
            scope(&mut q, "t", key);
            q.and_where(col("t", "type_id").eq(type_id))
                .and_where(col("t", "owner_kind").eq(kind))
                .and_where(col("t", "owner_id").gt(&after))
                .order_by((Alias::new("t"), Alias::new("owner_id")), Order::Asc)
                .limit(MAX_ITEM_PAGE as u64);
            let rows = db!(tx.query_all(&q))?;
            if rows.is_empty() {
                break;
            }
            let ids = rows
                .into_iter()
                .map(|row| row.try_get::<String>("", "owner_id"))
                .collect::<Result<Vec<_>, _>>()?;
            after = ids.last().ok_or(ItemError::Schema)?.clone();
            validate_ids(
                tx,
                key,
                kind,
                ids.iter().map(String::as_str),
                reg,
                reject_new,
            )
            .await?;
        }
    }
    Ok(())
}
async fn property_users(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    path: &str,
    reference: Option<&str>,
    reg: &Registry,
    reject_new: bool,
    next: i64,
) -> ItemResult<()> {
    for kind in ["item", "edge"] {
        let mut after = String::new();
        loop {
            let mut q = Query::select();
            q.column((Alias::new("p"), Alias::new("owner_id")))
                .distinct()
                .from_as(
                    Alias::new(if reference.is_some() {
                        "weft_item_reference"
                    } else {
                        "weft_item_presence"
                    }),
                    Alias::new("p"),
                );
            scope(&mut q, "p", key);
            q.and_where(col("p", "owner_kind").eq(kind))
                .and_where(col("p", "property_name").eq(path))
                .and_where(col("p", "owner_id").gt(&after))
                .order_by((Alias::new("p"), Alias::new("owner_id")), Order::Asc)
                .limit(MAX_ITEM_PAGE as u64);
            if let Some(reference) = reference {
                q.and_where(col("p", "target_id").eq(reference));
            }
            let rows = db!(tx.query_all(&q))?;
            if rows.is_empty() {
                break;
            }
            let ids = rows
                .into_iter()
                .map(|row| row.try_get::<String>("", "owner_id"))
                .collect::<Result<Vec<_>, _>>()?;
            after = ids.last().ok_or(ItemError::Schema)?.clone();
            if reference.is_none() {
                let (table, field) = owner_table(kind)?;
                let mut owners = owner_query(key, kind)?;
                owners.and_where(col(table, field).is_in(ids.iter().map(String::as_str)));
                let owners = owner_rows(db!(tx.query_all(&owners))?, kind)?;
                let mut indexes =
                    graph_index::Batch::with_policy(tx, key, next, indexed_properties(reg));
                for owner in &owners {
                    indexes
                        .project_values(kind, &owner.id, true, &owner.properties)
                        .await?;
                }
                indexes.flush().await?;
            }
            validate_ids(
                tx,
                key,
                kind,
                ids.iter().map(String::as_str),
                reg,
                reject_new,
            )
            .await?;
        }
    }
    Ok(())
}
async fn relation_users(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    relation: Option<&str>,
    source: Option<&str>,
    endpoint: Option<&str>,
    reg: &Registry,
    reject_new: bool,
) -> ItemResult<()> {
    let mut after = String::new();
    loop {
        let mut query = owner_query(key, "edge")?;
        query
            .and_where(col("weft_item_edge", "edge_id").gt(&after))
            .order_by(Alias::new("edge_id"), Order::Asc)
            .limit(MAX_ITEM_PAGE as u64);
        if let Some(relation) = relation {
            query.and_where(col("weft_item_edge", "relation").eq(relation));
        }
        if let Some(source) = source {
            query.and_where(col("weft_item_edge", "parent_id").eq(source));
        }
        if let Some(endpoint) = endpoint {
            query.cond_where(
                Cond::any()
                    .add(col("weft_item_edge", "parent_id").eq(endpoint))
                    .add(col("weft_item_edge", "child_id").eq(endpoint)),
            );
        }
        let owners = owner_rows(db!(tx.query_all(&query))?, "edge")?;
        let Some(last) = owners.last() else {
            break;
        };
        after = last.id.clone();
        validate_page(
            tx,
            key,
            "edge",
            &owners,
            reg,
            IssueMode::Reconcile { reject_new },
        )
        .await?;
    }
    Ok(())
}
pub(super) async fn reconcile<'a>(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    changes: impl Iterator<Item = &'a Changes>,
    reject_new: bool,
    next: i64,
) -> ItemResult<()> {
    let reg = registry(tx, key).await?;
    if reg.types.is_empty() && reg.properties.is_empty() && reg.relations.is_empty() {
        return Ok(());
    }
    let mut all = Changes::default();
    for c in changes {
        all.items.extend(c.items.iter().cloned());
        all.edges.extend(c.edges.iter().cloned());
        all.endpoints.extend(c.endpoints.iter().cloned());
        all.definitions.extend(c.definitions.iter().cloned());
        all.relation_sources
            .extend(c.relation_sources.iter().cloned());
    }
    validate_ids(
        tx,
        key,
        "item",
        all.items.iter().map(String::as_str),
        &reg,
        reject_new,
    )
    .await?;
    validate_ids(
        tx,
        key,
        "edge",
        all.edges.iter().map(String::as_str),
        &reg,
        reject_new,
    )
    .await?;
    if !all.definitions.is_empty() {
        validate_ids(
            tx,
            key,
            "item",
            reg.definition_issues.keys().map(String::as_str),
            &reg,
            reject_new,
        )
        .await?;
    }
    for (kind, name) in all.definitions {
        if kind == "type" {
            type_users(tx, key, &name, &reg, reject_new).await?;
        } else if kind == "property" {
            property_users(tx, key, &name, None, &reg, reject_new, next).await?;
        } else {
            relation_users(tx, key, Some(&name), None, None, &reg, reject_new).await?;
        }
    }
    for id in all.endpoints {
        for (name, selected) in &reg.properties {
            if matches!(&selected.rule, Some(Rule::Property(rule)) if rule.value_type == ItemSchemaValueType::Ref)
            {
                property_users(tx, key, name, Some(&id), &reg, reject_new, next).await?;
            }
        }
        if !reg.relations.is_empty() {
            relation_users(tx, key, None, None, Some(&id), &reg, reject_new).await?;
            one_target_users(tx, key, &id, &reg, reject_new).await?;
        }
    }
    for (relation, source) in all.relation_sources {
        if matches!(reg.relations.get(&relation).and_then(|s| s.rule.as_ref()), Some(Rule::Relation(rule)) if rule.cardinality == ItemSchemaCardinality::One)
        {
            relation_users(
                tx,
                key,
                Some(&relation),
                Some(&source),
                None,
                &reg,
                reject_new,
            )
            .await?;
        }
    }
    Ok(())
}
pub(super) async fn rebuild(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    next: i64,
) -> ItemResult<()> {
    let reg = registry(tx, key).await?;
    if reg.types.is_empty() && reg.properties.is_empty() && reg.relations.is_empty() {
        return Ok(());
    }
    // item_rebuild cleared issues in this transaction before reconstructing the
    // canonical owners and definitions. Read each owner's validation fields once.
    for kind in ["item", "edge"] {
        let (table, field) = owner_table(kind)?;
        let mut after = String::new();
        loop {
            let mut query = owner_query(key, kind)?;
            query
                .and_where(col(table, field).gt(&after))
                .order_by(Alias::new(field), Order::Asc)
                .limit(MAX_ITEM_PAGE as u64);
            let owners = owner_rows(db!(tx.query_all(&query))?, kind)?;
            let Some(last) = owners.last() else {
                break;
            };
            after = last.id.clone();
            let mut indexes =
                graph_index::Batch::with_policy(tx, key, next, indexed_properties(&reg));
            for owner in &owners {
                indexes
                    .project_values(kind, &owner.id, true, &owner.properties)
                    .await?;
            }
            indexes.flush().await?;
            validate_page(tx, key, kind, &owners, &reg, IssueMode::Cleared).await?;
        }
    }
    Ok(())
}
impl Store {
    pub async fn item_schema_issues(
        &self,
        key: &ItemSpaceKey,
        after: &str,
        limit: u32,
    ) -> ItemResult<ItemSchemaIssueList> {
        crdt::validate_key(key)?;
        if limit == 0 || limit > MAX_ITEM_PAGE || after.len() > 2048 {
            return Err(ItemError::InvalidPage);
        }
        let mut query = issue::Entity::find()
            .filter(issue::Column::AppId.eq(&key.app_id))
            .filter(issue::Column::WorkspaceId.eq(&key.workspace_id));
        if !after.is_empty() {
            let (scope, kind, id, schema, code): (ItemSpaceKey, String, String, String, String) =
                serde_json::from_str(after).map_err(|_| ItemError::InvalidPage)?;
            if &scope != key
                || !matches!(kind.as_str(), "item" | "edge")
                || crdt::node_id(&id).is_err()
                || crdt::node_id(&schema).is_err()
                || parse_code(&code).is_err()
            {
                return Err(ItemError::InvalidPage);
            }
            query = query.filter(
                Cond::any()
                    .add(issue::Column::OwnerKind.gt(&kind))
                    .add(
                        Cond::all()
                            .add(issue::Column::OwnerKind.eq(&kind))
                            .add(issue::Column::OwnerId.gt(&id)),
                    )
                    .add(
                        Cond::all()
                            .add(issue::Column::OwnerKind.eq(&kind))
                            .add(issue::Column::OwnerId.eq(&id))
                            .add(issue::Column::SchemaId.gt(&schema)),
                    )
                    .add(
                        Cond::all()
                            .add(issue::Column::OwnerKind.eq(&kind))
                            .add(issue::Column::OwnerId.eq(&id))
                            .add(issue::Column::SchemaId.eq(&schema))
                            .add(issue::Column::Code.gt(&code)),
                    ),
            );
        }
        let mut rows = db!(query
            .order_by_asc(issue::Column::OwnerKind)
            .order_by_asc(issue::Column::OwnerId)
            .order_by_asc(issue::Column::SchemaId)
            .order_by_asc(issue::Column::Code)
            .limit(u64::from(limit) + 1)
            .all(&self.connection))?;
        let has_more = rows.len() > limit as usize;
        rows.truncate(limit as usize);
        let mut through = after.to_owned();
        let mut entries = Vec::with_capacity(rows.len());
        for row in rows {
            through = serde_json::to_string(&(
                key,
                &row.owner_kind,
                &row.owner_id,
                &row.schema_id,
                &row.code,
            ))
            .map_err(|_| ItemError::Schema)?;
            let subject = match row.owner_kind.as_str() {
                "item" => ItemGraphRef::Item(row.owner_id),
                "edge" => ItemGraphRef::Edge(row.owner_id),
                _ => return Err(ItemError::Schema),
            };
            entries.push(ItemSchemaIssue {
                subject,
                schema_id: row.schema_id,
                code: parse_code(&row.code)?,
            });
        }
        Ok(ItemSchemaIssueList {
            entries,
            through,
            has_more,
        })
    }
}
