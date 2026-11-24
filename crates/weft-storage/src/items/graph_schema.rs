//! Declarative schema Items and deterministic semantic-conflict projections.
//! Invalid CRDT structure is rejected; semantic conflicts from concurrency remain facts.
use super::{
    apply_timing::{RebuildDetail, RebuildDetails, RebuildPhase, RebuildTimer},
    crdt,
    entities::{edge, item},
    physical_keys::OwnerKind,
    query_source::{QuerySource, QueryTable},
    *,
};
use crate::{Store, repository::db};
use loro::LoroMap;
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseTransaction, EntityTrait, IntoActiveModel, QueryFilter,
    QueryOrder, QuerySelect, Schema,
    sea_query::{Alias, Cond, Expr, ExprTrait, Index, OnConflict, Order, Query, SelectStatement},
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap};

mod additive;
mod validation;
pub(super) use validation::{
    Endpoint, EndpointLookup, EndpointView, Owner, Relation, compute_owner_issues,
};
use validation::{
    IssueMode, owner_query, owner_rows, owner_table, validate_ids, validate_ids_with_known,
    validate_page, validate_page_refs,
};

const MAX_DEFINITIONS: usize = 1024;
#[derive(Default)]
pub(super) struct Changes {
    pub items: BTreeSet<String>,
    pub edges: BTreeSet<String>,
    reference_targets: BTreeSet<String>,
    relation_endpoints: BTreeSet<String>,
    // Some(id) is a single active property definition whose only edit enabled
    // its value index. None, including repeated edits to the same registration,
    // keeps the general reconciliation path.
    definitions: BTreeMap<(String, String), Option<String>>,
    pub relation_sources: BTreeSet<(String, String)>,
}
impl Changes {
    fn record_definition(&mut self, key: (String, String), enable: Option<String>) {
        self.definitions
            .entry(key)
            .and_modify(|prior| *prior = None)
            .or_insert(enable);
    }
}
mod definition {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "weft_item_definition")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub space_id: i64,
        #[sea_orm(primary_key, auto_increment = false)]
        pub item_id: Vec<u8>,
        pub kind: String,
        pub name_id: i64,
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
        pub space_id: i64,
        #[sea_orm(primary_key, auto_increment = false)]
        pub owner_kind: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub owner_id: Vec<u8>,
        #[sea_orm(primary_key, auto_increment = false)]
        pub schema_id: Vec<u8>,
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

pub(super) const REBUILD_INDEX_NAMES: [&str; 1] = ["weft_item_definition_name"];

pub(super) async fn create_schema(tx: &DatabaseTransaction) -> ItemResult<()> {
    let schema = Schema::new(tx.get_database_backend());
    let mut definitions = schema.create_table_from_entity(definition::Entity);
    definitions.check(physical_keys::uuid_check(
        tx.get_database_backend(),
        Expr::col(definition::Column::ItemId),
    ));
    let mut issues = schema.create_table_from_entity(issue::Entity);
    for column in [issue::Column::OwnerId, issue::Column::SchemaId] {
        issues.check(physical_keys::uuid_check(
            tx.get_database_backend(),
            Expr::col(column),
        ));
    }
    for table in [definitions, issues] {
        db!(tx.execute(&table))?;
    }
    create_rebuild_indexes(tx).await
}

pub(super) async fn create_rebuild_indexes(tx: &DatabaseTransaction) -> ItemResult<()> {
    db!(tx.execute(
        &Index::create()
            .name("weft_item_definition_name")
            .table(definition::Entity)
            .col(definition::Column::SpaceId)
            .col(definition::Column::Kind)
            .col(definition::Column::NameId)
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
pub(super) async fn clear(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    all: bool,
) -> ItemResult<()> {
    RebuildTimer::start(RebuildPhase::ClearDefinitions).finish({
        let mut query = definition::Entity::delete_many();
        if !all {
            query = query.filter(
                definition::Column::SpaceId
                    .into_expr()
                    .eq(physical_keys::space_expr(key)),
            );
        }
        db!(query.exec(tx))
    })?;
    RebuildTimer::start(RebuildPhase::ClearIssues).finish({
        let mut query = issue::Entity::delete_many();
        if !all {
            query = query.filter(
                issue::Column::SpaceId
                    .into_expr()
                    .eq(physical_keys::space_expr(key)),
            );
        }
        db!(query.exec(tx))
    })?;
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
pub(super) fn registration(
    kind: ItemContentKind,
    types: &[String],
    properties: &ItemProperties,
) -> ItemResult<Option<String>> {
    let Some(schema_kind) = schema_kind(types)? else {
        return Ok(None);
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
    Ok(Some(
        serde_json::to_string(&registration).map_err(|_| ItemError::Schema)?,
    ))
}

pub(super) struct DecodedDefinition {
    pub item_id: Vec<u8>,
    pub kind: String,
    pub name: String,
    pub active: bool,
    pub definition: String,
}

pub(super) fn extract_definition(
    meta: &LoroMap,
    value: &Item,
) -> ItemResult<Option<DecodedDefinition>> {
    let raw = crdt::scalar_string(meta, crdt::SCHEMA_REGISTRATION)?;
    let kind = schema_kind(&value.summary.types)?;
    if raw.is_none() && kind.is_none() {
        return Ok(None);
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
    let body = value
        .properties
        .get(SCHEMA_DEFINITION_PROPERTY)
        .cloned()
        .unwrap_or(serde_json::Value::Null);
    Ok(Some(DecodedDefinition {
        item_id: physical_keys::uuid_bytes(&value.summary.id)?,
        kind: registration.kind,
        name: registration.name,
        active: value.summary.alive,
        definition: serde_json::to_string(&body).map_err(|_| ItemError::Schema)?,
    }))
}

#[expect(
    clippy::too_many_arguments,
    reason = "The schema projection needs current and previous values under the same write transaction."
)]
pub(super) async fn project_item(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    space_id: Option<i64>,
    raw: Option<String>,
    value: &Item,
    types_json: &str,
    old: Option<&item::Model>,
    changes: &mut Changes,
    next: i64,
    has_retainers: bool,
) -> ItemResult<bool> {
    let id = &value.summary.id;
    changes.items.insert(id.clone());
    if old.is_none_or(|v| v.types != types_json || v.alive != value.summary.alive) {
        // A missing Ref can predate its target. An Entry requires both endpoints
        // at projection time, so a new Item has no previous incident Entries.
        // New Entries and their relation cardinalities are already tracked.
        changes.reference_targets.insert(id.clone());
        if old.is_some() {
            changes.relation_endpoints.insert(id.clone());
        }
    }
    let old_types: Vec<String> = old
        .map(|v| serde_json::from_str(&v.types).map_err(|_| ItemError::Schema))
        .transpose()?
        .unwrap_or_default();
    let prior_kind = schema_kind(&old_types)?;
    let kind = schema_kind(&value.summary.types)?;
    if raw.is_none() && kind.is_none() && prior_kind.is_none() {
        return Ok(false);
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
    let space_id = match space_id {
        Some(id) => id,
        None => physical_keys::ensure_space(tx, key).await?,
    };
    let name_id = physical_keys::intern_name(tx, space_id, &registration.name).await?;
    let item_id = physical_keys::uuid_bytes(id)?;
    let existing = db!(definition::Entity::find_by_id((space_id, item_id.clone())).one(tx))?;
    if let Some(existing) = &existing {
        if existing.kind != registration.kind || existing.name_id != name_id {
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
        space_id,
        item_id: item_id.clone(),
        kind: registration.kind,
        name_id,
        active: value.summary.alive,
        definition: serde_json::to_string(&body).map_err(|_| ItemError::Schema)?,
        valid_from: next,
    };
    if existing
        .as_ref()
        .is_some_and(|old| old.active == model.active && old.definition == model.definition)
    {
        return Ok(false);
    }
    // Capture the prior rule while it is still available, before upserting
    // this definition. Reconcile checks the winner against the final registry.
    let enable = additive::only_enables_index(existing.as_ref(), &model, &registration.name)
        .then(|| id.clone());
    changes.record_definition((model.kind.clone(), registration.name.clone()), enable);
    if existing.is_some() && has_retainers {
        retained_inputs::capture(
            tx,
            key,
            QueryTable::Definition,
            Cond::all().add(definition::Column::ItemId.eq(item_id)),
            next,
        )
        .await?;
    }
    db!(definition::Entity::insert(model.into_active_model())
        .on_conflict(
            OnConflict::columns([definition::Column::SpaceId, definition::Column::ItemId])
                .update_columns([
                    definition::Column::Active,
                    definition::Column::Definition,
                    definition::Column::ValidFrom,
                ])
                .to_owned()
        )
        .exec_without_returning(tx))?;
    Ok(true)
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
pub(super) struct Registry {
    types: BTreeMap<String, Selected>,
    properties: BTreeMap<String, Selected>,
    relations: BTreeMap<String, Selected>,
    definition_issues: BTreeMap<String, BTreeSet<(String, ItemSchemaIssueCode)>>,
}
impl Registry {
    pub(super) fn is_empty(&self) -> bool {
        self.types.is_empty() && self.properties.is_empty() && self.relations.is_empty()
    }

    pub(super) fn cardinality_one_schema(&self, relation: &str) -> Option<&str> {
        let selected = self.relations.get(relation)?;
        (selected.active
            && matches!(
                &selected.rule,
                Some(Rule::Relation(rule)) if rule.cardinality == ItemSchemaCardinality::One
            ))
        .then_some(selected.id.as_str())
    }
}
pub(super) async fn load_registry(
    conn: &impl ConnectionTrait,
    key: &ItemSpaceKey,
) -> ItemResult<Registry> {
    registry(conn, key).await
}
pub(super) fn cardinality_code_text() -> ItemResult<String> {
    code_text(ItemSchemaIssueCode::Cardinality)
}
struct RegisteredDefinition {
    item_id: String,
    kind: String,
    name: String,
    active: bool,
    definition: String,
}
fn parse_rule(row: &RegisteredDefinition) -> Option<Rule> {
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
    registry_at(tx, key, &QuerySource::current()).await
}

async fn registry_at(
    conn: &impl ConnectionTrait,
    key: &ItemSpaceKey,
    input: &QuerySource,
) -> ItemResult<Registry> {
    let query = Query::select()
        .columns(
            ["item_id", "kind", "active", "definition"]
                .map(|name| (Alias::new("d"), Alias::new(name))),
        )
        .expr_as(
            physical_keys::name_value(col("d", "name_id")),
            Alias::new("name"),
        )
        .from(input.table_as(QueryTable::Definition, "d"))
        .cond_where(input.scope(key, "d"))
        .order_by((Alias::new("d"), Alias::new("item_id")), Order::Asc)
        .limit(MAX_DEFINITIONS as u64 + 1)
        .to_owned();
    let rows = db!(conn.query_all(&query))?
        .into_iter()
        .map(|row| {
            Ok(RegisteredDefinition {
                item_id: physical_keys::uuid_result(&row, "", "item_id")?,
                kind: row.try_get("", "kind")?,
                name: row.try_get("", "name")?,
                active: row.try_get("", "active")?,
                definition: row.try_get("", "definition")?,
            })
        })
        .collect::<ItemResult<Vec<_>>>()?;
    registry_rows(rows)
}

fn registry_rows(rows: Vec<RegisteredDefinition>) -> ItemResult<Registry> {
    if rows.len() > MAX_DEFINITIONS {
        return Err(ItemError::Capacity);
    }
    let mut groups: BTreeMap<(String, String), Vec<RegisteredDefinition>> = BTreeMap::new();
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

pub(super) fn indexed_properties(reg: &Registry) -> BTreeSet<String> {
    reg.properties
        .iter()
        .filter(|&(_name, selected)| {
            selected.active
                && matches!(&selected.rule, Some(Rule::Property(rule)) if rule.value_index)
        })
        .map(|(name, _selected)| name.clone())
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
    if !input.is_resolved() {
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
    if !input.is_resolved() {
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
    if !input.is_resolved() {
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
    query.cond_where(physical_keys::scope(key, table));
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
        let mut after = 0_i64;
        loop {
            // A target's visibility changes the count for its source's other
            // edges too. Page only those sources through the target index.
            let sources = db!(edge::Entity::find()
                .select_only()
                .column(edge::Column::ParentKey)
                .distinct()
                .filter(
                    edge::Column::SpaceId
                        .into_expr()
                        .eq(physical_keys::space_expr(key))
                )
                .filter(
                    edge::Column::ChildKey
                        .into_expr()
                        .eq(physical_keys::item_key(
                            physical_keys::space_expr(key),
                            physical_keys::uuid_bytes(target)?
                        ))
                )
                .filter(
                    edge::Column::RelationId
                        .into_expr()
                        .eq(physical_keys::name_expr(
                            physical_keys::space_expr(key),
                            relation
                        ))
                )
                .filter(edge::Column::Alive.eq(true))
                .filter(edge::Column::ParentKey.gt(after))
                .order_by_asc(edge::Column::ParentKey)
                .limit(MAX_ITEM_PAGE as u64)
                .into_tuple::<i64>()
                .all(tx))?;
            if sources.is_empty() {
                break;
            }
            for source in sources {
                relation_users(tx, key, relation, Some(Expr::val(source)), reg, reject_new).await?;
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
    for (kind, owner_kind) in [("item", OwnerKind::Item), ("edge", OwnerKind::Edge)] {
        let mut after = 0_i64;
        loop {
            let mut q = Query::select();
            q.column((Alias::new("t"), Alias::new("owner_key")))
                .from_as(Alias::new("weft_item_type"), Alias::new("t"));
            scope(&mut q, "t", key);
            q.and_where(col("t", "type_id").eq(physical_keys::name_expr(
                physical_keys::space_expr(key),
                type_id,
            )))
            .and_where(col("t", "owner_kind").eq(owner_kind.as_i64()))
            .and_where(col("t", "owner_key").gt(after))
            .order_by((Alias::new("t"), Alias::new("owner_key")), Order::Asc)
            .limit(MAX_ITEM_PAGE as u64);
            let rows = db!(tx.query_all(&q))?;
            if rows.is_empty() {
                break;
            }
            let keys = rows
                .iter()
                .map(|row| row.try_get::<i64>("", "owner_key").map_err(ItemError::from))
                .collect::<ItemResult<Vec<_>>>()?;
            after = *keys.last().ok_or(ItemError::Schema)?;
            let (table, _) = owner_table(kind)?;
            // One bounded primary-key lookup recovers public UUIDs and validation fields.
            let mut query = owner_query(key, kind)?;
            query.and_where(col(table, "local_id").is_in(keys));
            let owners = owner_rows(db!(tx.query_all(&query))?, kind)?;
            validate_page(
                tx,
                key,
                kind,
                &owners,
                reg,
                IssueMode::Reconcile { reject_new },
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
    reg: &Registry,
    reject_new: bool,
    next: i64,
) -> ItemResult<()> {
    for (kind, owner_kind) in [("item", OwnerKind::Item), ("edge", OwnerKind::Edge)] {
        let mut after = 0_i64;
        loop {
            let mut q = Query::select();
            q.column((Alias::new("p"), Alias::new("owner_key")))
                .from_as(Alias::new("weft_item_presence"), Alias::new("p"));
            scope(&mut q, "p", key);
            q.and_where(col("p", "owner_kind").eq(owner_kind.as_i64()))
                .and_where(col("p", "property_id").eq(physical_keys::name_expr(
                    physical_keys::space_expr(key),
                    path,
                )))
                .and_where(col("p", "owner_key").gt(after))
                .order_by((Alias::new("p"), Alias::new("owner_key")), Order::Asc)
                .limit(MAX_ITEM_PAGE as u64);
            let rows = db!(tx.query_all(&q))?;
            if rows.is_empty() {
                break;
            }
            let keys = rows
                .iter()
                .map(|row| row.try_get::<i64>("", "owner_key").map_err(ItemError::from))
                .collect::<ItemResult<Vec<_>>>()?;
            after = *keys.last().ok_or(ItemError::Schema)?;
            let (table, _) = owner_table(kind)?;
            let mut query = owner_query(key, kind)?;
            query.and_where(col(table, "local_id").is_in(keys));
            let owners = owner_rows(db!(tx.query_all(&query))?, kind)?;
            let mut indexes =
                graph_index::Batch::with_policy(tx, key, next, indexed_properties(reg)).await?;
            for owner in &owners {
                indexes
                    .project_values(owner.key, true, &owner.properties)
                    .await?;
            }
            indexes.flush().await?;
            validate_page(
                tx,
                key,
                kind,
                &owners,
                reg,
                IssueMode::Reconcile { reject_new },
            )
            .await?;
        }
    }
    Ok(())
}

fn reference_page(
    space_id: i64,
    property_id: i64,
    targets: &[Vec<u8>],
    after: Option<Expr>,
) -> SelectStatement {
    let mut q = Query::select();
    let order = ["target_id", "owner_kind", "owner_key"];
    q.columns(order.map(Alias::new))
        .from_as(Alias::new("weft_item_eav_ref"), Alias::new("r"));
    q.and_where(col("r", "space_id").eq(space_id))
        .and_where(col("r", "property_id").eq(property_id))
        .and_where(col("r", "target_id").is_in(targets.iter().cloned()))
        .limit(MAX_ITEM_PAGE as u64);
    // Seek in lookup-index order even when one target has many users.
    // Both the returned page and the input parameter set stay bounded.
    for column in order {
        q.order_by((Alias::new("r"), Alias::new(column)), Order::Asc);
    }
    if let Some(after) = after {
        q.and_where(Expr::tuple(order.map(|name| col("r", name))).gt(after));
    }
    q
}

async fn reference_users(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    space_id: Option<i64>,
    mut dict_cache: Option<&mut physical_keys::DictionaryCache>,
    targets: &BTreeSet<String>,
    reg: &Registry,
    reject_new: bool,
) -> ItemResult<()> {
    if targets.is_empty() {
        return Ok(());
    }
    let ref_properties: Vec<&str> = reg
        .properties
        .iter()
        .filter_map(|(name, selected)| {
            matches!(&selected.rule, Some(Rule::Property(rule)) if rule.value_type == ItemSchemaValueType::Ref)
                .then_some(name.as_str())
        })
        .collect();
    if ref_properties.is_empty() {
        return Ok(());
    }
    let space_id = match space_id {
        Some(id) => id,
        None => match physical_keys::find_space(tx, key).await? {
            Some(id) => id,
            None => return Ok(()),
        },
    };
    let targets = targets
        .iter()
        .map(|target| physical_keys::uuid_bytes(target))
        .collect::<ItemResult<Vec<_>>>()?;
    let chunk_size = 512usize;
    for name in ref_properties {
        let property_id = match dict_cache.as_deref_mut() {
            Some(cache) => cache.find_name(tx, space_id, name).await?,
            None => physical_keys::find_name(tx, space_id, name).await?,
        };
        let Some(property_id) = property_id else {
            continue;
        };
        for targets in targets.chunks(chunk_size) {
            let mut after = None;
            loop {
                let q = reference_page(space_id, property_id, targets, after);
                let rows = db!(tx.query_all(&q))?;
                let Some(last) = rows.last() else {
                    break;
                };
                after = Some(Expr::tuple([
                    Expr::val(last.try_get::<Vec<u8>>("", "target_id")?),
                    Expr::val(last.try_get::<i64>("", "owner_kind")?),
                    Expr::val(last.try_get::<i64>("", "owner_key")?),
                ]));
                let mut items = BTreeSet::new();
                let mut edges = BTreeSet::new();
                for row in rows {
                    let kind: i64 = row.try_get("", "owner_kind")?;
                    let keys = if kind == OwnerKind::Item.as_i64() {
                        &mut items
                    } else if kind == OwnerKind::Edge.as_i64() {
                        &mut edges
                    } else {
                        return Err(ItemError::Schema);
                    };
                    keys.insert(row.try_get::<i64>("", "owner_key")?);
                }
                for (kind, keys) in [("item", items), ("edge", edges)] {
                    if keys.is_empty() {
                        continue;
                    }
                    let (table, _) = owner_table(kind)?;
                    let mut query = owner_query(key, kind)?;
                    query.and_where(col(table, "local_id").is_in(keys));
                    let owners = owner_rows(db!(tx.query_all(&query))?, kind)?;
                    validate_page(
                        tx,
                        key,
                        kind,
                        &owners,
                        reg,
                        IssueMode::Reconcile { reject_new },
                    )
                    .await?;
                }
            }
        }
    }
    Ok(())
}

async fn endpoint_relation_users(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    endpoint: &str,
    reg: &Registry,
    reject_new: bool,
) -> ItemResult<()> {
    let endpoint = physical_keys::item_key(
        physical_keys::space_expr(key),
        physical_keys::uuid_bytes(endpoint)?,
    );
    // Follow each endpoint index's full order, including tombstones. Ordering
    // only by edge_id makes sparse endpoints scan the whole space's edges.
    for (endpoint_column, order) in [
        (
            "parent_key",
            &["relation_id", "alive", "position", "edge_id"][..],
        ),
        ("child_key", &["alive", "relation_id", "edge_id"][..]),
    ] {
        let outgoing = endpoint_column == "parent_key";
        let mut after: Option<Expr> = None;
        loop {
            let mut query = owner_query(key, "edge")?;
            query
                .column(Alias::new("relation_id"))
                .and_where(col("weft_item_edge", endpoint_column).eq(endpoint.clone()))
                .limit(MAX_ITEM_PAGE as u64);
            if outgoing {
                query.column(Alias::new("position"));
            } else {
                // Self-loops were already validated in the outgoing pass.
                query.and_where(col("weft_item_edge", "parent_key").ne(endpoint.clone()));
            }
            if let Some(after) = after.take() {
                query.and_where(
                    Expr::tuple(order.iter().map(|name| col("weft_item_edge", name))).gt(after),
                );
            }
            for name in order {
                query.order_by(
                    (Alias::new("weft_item_edge"), Alias::new(*name)),
                    Order::Asc,
                );
            }
            let rows = db!(tx.query_all(&query))?;
            let Some(last) = rows.last() else {
                break;
            };
            let relation = Expr::value(last.try_get::<i64>("", "relation_id")?);
            let alive = Expr::value(last.try_get::<bool>("", "alive")?);
            let mut values = if outgoing {
                vec![
                    relation,
                    alive,
                    Expr::value(last.try_get::<Vec<u8>>("", "position")?),
                ]
            } else {
                vec![alive, relation]
            };
            values.push(Expr::value(last.try_get::<Vec<u8>>("", "owner_id")?));
            after = Some(Expr::tuple(values));
            let owners = owner_rows(rows, "edge")?;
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
    }
    Ok(())
}
async fn relation_users(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    relation: &str,
    source: Option<Expr>,
    reg: &Registry,
    reject_new: bool,
) -> ItemResult<()> {
    let table = "weft_item_edge";
    let relation = physical_keys::name_expr(physical_keys::space_expr(key), relation);
    // Page both visibility ranges in the relation index's order. Schema changes
    // revalidate tombstones too, including parallel edges and self-links.
    for alive in [false, true] {
        let mut after: Option<Expr> = None;
        loop {
            let mut query = owner_query(key, "edge")?;
            query
                .columns(["parent_key", "child_key"].map(Alias::new))
                .and_where(col(table, "relation_id").eq(relation.clone()))
                .and_where(col(table, "alive").eq(alive))
                .limit(MAX_ITEM_PAGE as u64);
            if let Some(source) = &source {
                query.and_where(col(table, "parent_key").eq(source.clone()));
            }
            let order = ["parent_key", "child_key", "edge_id"];
            if let Some(after) = after.take() {
                query.and_where(Expr::tuple(order.map(|name| col(table, name))).gt(after));
            }
            for name in order {
                query.order_by((Alias::new(table), Alias::new(name)), Order::Asc);
            }
            let rows = db!(tx.query_all(&query))?;
            let Some(last) = rows.last() else { break };
            after = Some(Expr::tuple([
                Expr::val(last.try_get::<i64>("", "parent_key")?),
                Expr::val(last.try_get::<i64>("", "child_key")?),
                Expr::val(last.try_get::<Vec<u8>>("", "owner_id")?),
            ]));
            let owners = owner_rows(rows, "edge")?;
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
    }
    Ok(())
}
pub(super) struct ReconcileInput<'a> {
    pub space_id: Option<i64>,
    pub registry: Option<&'a Registry>,
    pub projected_items: &'a BTreeMap<String, Owner>,
    pub projected_edges: &'a BTreeMap<String, Owner>,
    pub known_endpoints: &'a HashMap<uuid::Uuid, Endpoint>,
    pub dict_cache: &'a mut physical_keys::DictionaryCache,
}

pub(super) async fn reconcile_with_context<'a>(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    changes: impl Iterator<Item = &'a Changes>,
    reject_new: bool,
    next: i64,
    input: Option<ReconcileInput<'_>>,
) -> ItemResult<()> {
    let mut all = Changes::default();
    for c in changes {
        all.items.extend(c.items.iter().cloned());
        all.edges.extend(c.edges.iter().cloned());
        all.reference_targets
            .extend(c.reference_targets.iter().cloned());
        all.relation_endpoints
            .extend(c.relation_endpoints.iter().cloned());
        for (definition, enable) in &c.definitions {
            all.record_definition(definition.clone(), enable.clone());
        }
        all.relation_sources
            .extend(c.relation_sources.iter().cloned());
    }
    let owned_reg;
    let reg = match input
        .as_ref()
        .and_then(|ctx| all.definitions.is_empty().then_some(ctx.registry).flatten())
    {
        Some(reg) => reg,
        None => {
            owned_reg = registry(tx, key).await?;
            &owned_reg
        }
    };
    if reg.types.is_empty() && reg.properties.is_empty() && reg.relations.is_empty() {
        return Ok(());
    }
    let empty_owners = BTreeMap::new();
    let empty_endpoints = HashMap::new();
    let (space_id, projected_items, projected_edges, known_endpoints, dict_cache) = match input {
        Some(ctx) => (
            ctx.space_id,
            ctx.projected_items,
            ctx.projected_edges,
            ctx.known_endpoints,
            Some(ctx.dict_cache),
        ),
        None => (None, &empty_owners, &empty_owners, &empty_endpoints, None),
    };
    for (kind, ids, projected) in [
        ("item", &all.items, projected_items),
        ("edge", &all.edges, projected_edges),
    ] {
        if ids.is_empty() {
            continue;
        }
        let mut in_memory = Vec::new();
        let mut missing = Vec::new();
        for id in ids {
            if let Some(owner) = projected.get(id) {
                in_memory.push(owner);
            } else {
                missing.push(id.as_str());
            }
        }
        for page in in_memory.chunks(MAX_ITEM_PAGE as usize) {
            validate_page_refs(
                tx,
                key,
                space_id,
                kind,
                page,
                reg,
                IssueMode::Reconcile { reject_new },
                known_endpoints,
            )
            .await?;
        }
        if !missing.is_empty() {
            validate_ids_with_known(
                tx,
                key,
                space_id,
                kind,
                missing.into_iter(),
                reg,
                reject_new,
                known_endpoints,
            )
            .await?;
        }
    }
    if !all.definitions.is_empty() {
        validate_ids(
            tx,
            key,
            "item",
            reg.definition_issues.keys().map(String::as_str),
            reg,
            reject_new,
        )
        .await?;
    }
    // A mixed definition change must retain the existing full fanout, which
    // may itself already have projected values for the same owners.
    let single_definition = all.definitions.len() == 1;
    for ((kind, name), enable) in all.definitions {
        if kind == "type" {
            type_users(tx, key, &name, reg, reject_new).await?;
        } else if kind == "property" {
            if single_definition
                && enable
                    .as_deref()
                    .is_some_and(|id| additive::is_winner(reg, &name, id))
            {
                additive::project(tx, key, &name, reg, next).await?;
            } else {
                property_users(tx, key, &name, reg, reject_new, next).await?;
            }
        } else {
            relation_users(tx, key, &name, None, reg, reject_new).await?;
        }
    }
    reference_users(
        tx,
        key,
        space_id,
        dict_cache,
        &all.reference_targets,
        reg,
        reject_new,
    )
    .await?;
    if !reg.relations.is_empty() {
        for id in all.relation_endpoints {
            endpoint_relation_users(tx, key, &id, reg, reject_new).await?;
            one_target_users(tx, key, &id, reg, reject_new).await?;
        }
    }
    for (relation, source) in all.relation_sources {
        if matches!(reg.relations.get(&relation).and_then(|s| s.rule.as_ref()), Some(Rule::Relation(rule)) if rule.cardinality == ItemSchemaCardinality::One)
        {
            relation_users(
                tx,
                key,
                &relation,
                Some(physical_keys::item_key(
                    physical_keys::space_expr(key),
                    physical_keys::uuid_bytes(&source)?,
                )),
                reg,
                reject_new,
            )
            .await?;
        }
    }
    Ok(())
}
/// Populate values and revalidate every owner after an unretained full rebuild.
/// The caller must have cleared Property/Time and issues in this transaction,
/// and projected all canonical owners and definitions without value indexes.
#[allow(dead_code)]
pub(super) async fn rebuild_cleared(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    next: i64,
    timing: &mut RebuildDetails,
) -> ItemResult<()> {
    let reg = timing
        .start(RebuildDetail::RegistryLoad)
        .finish(registry(tx, key).await)?;
    if reg.types.is_empty() && reg.properties.is_empty() && reg.relations.is_empty() {
        return Ok(());
    }
    // item_rebuild cleared issues in this transaction before reconstructing the
    // canonical owners and definitions. Read each owner's validation fields once.
    for kind in ["item", "edge"] {
        let (table, field) = owner_table(kind)?;
        let mut after = Vec::<u8>::new();
        loop {
            let mut query = owner_query(key, kind)?;
            query
                .and_where(col(table, field).gt(after.clone()))
                .order_by(Alias::new(field), Order::Asc)
                .limit(MAX_ITEM_PAGE as u64);
            let mut page = timing.start(RebuildDetail::RegistryOwnerPage);
            let rows = page.check(db!(tx.query_all(&query)))?;
            let owners = page.finish(owner_rows(rows, kind))?;
            let Some(last) = owners.last() else {
                break;
            };
            after = physical_keys::uuid_bytes(&last.id)?;
            let mut values = timing.start(RebuildDetail::RegistryValuesProject);
            let mut indexes = values.check(
                graph_index::Batch::with_policy(tx, key, next, indexed_properties(&reg)).await,
            )?;
            for owner in &owners {
                // These value tables are still empty for this owner. Inserting
                // directly needs neither a retained before-image nor deletion.
                values.check(
                    indexes
                        .project_values(owner.key, false, &owner.properties)
                        .await,
                )?;
            }
            values.finish(Ok::<_, ItemError>(()))?;
            timing
                .start(RebuildDetail::RegistryFlush)
                .finish(indexes.flush().await)?;
            timing
                .start(RebuildDetail::RegistryIssues)
                .finish(validate_page(tx, key, kind, &owners, &reg, IssueMode::Cleared).await)?;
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
        persistence::require_ready(&self.connection, key).await?;
        let mut query = issue::Entity::find().filter(
            issue::Column::SpaceId
                .into_expr()
                .eq(physical_keys::space_expr(key)),
        );
        if !after.is_empty() {
            let (format, scope, kind, id, schema, code): (
                i32,
                ItemSpaceKey,
                String,
                String,
                String,
                String,
            ) = serde_json::from_str(after).map_err(|_| ItemError::InvalidPage)?;
            if format != schema::SCHEMA_VERSION
                || &scope != key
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
                            .add(issue::Column::OwnerId.gt(physical_keys::uuid_bytes(&id)?)),
                    )
                    .add(
                        Cond::all()
                            .add(issue::Column::OwnerKind.eq(&kind))
                            .add(issue::Column::OwnerId.eq(physical_keys::uuid_bytes(&id)?))
                            .add(issue::Column::SchemaId.gt(physical_keys::uuid_bytes(&schema)?)),
                    )
                    .add(
                        Cond::all()
                            .add(issue::Column::OwnerKind.eq(&kind))
                            .add(issue::Column::OwnerId.eq(physical_keys::uuid_bytes(&id)?))
                            .add(issue::Column::SchemaId.eq(physical_keys::uuid_bytes(&schema)?))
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
            let owner_id = physical_keys::uuid_string(&row.owner_id)?;
            let schema_id = physical_keys::uuid_string(&row.schema_id)?;
            through = serde_json::to_string(&(
                schema::SCHEMA_VERSION,
                key,
                &row.owner_kind,
                &owner_id,
                &schema_id,
                &row.code,
            ))
            .map_err(|_| ItemError::Schema)?;
            let subject = match row.owner_kind.as_str() {
                "item" => ItemGraphRef::Item(owner_id),
                "edge" => ItemGraphRef::Edge(owner_id),
                _ => return Err(ItemError::Schema),
            };
            entries.push(ItemSchemaIssue {
                subject,
                schema_id,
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

#[cfg(all(test, not(target_arch = "wasm32")))]
mod reference_plans {
    use super::*;
    use sea_orm::TransactionTrait;

    async fn contract(url: &str) {
        if url.starts_with("postgres") {
            Store::migrate(url).await.unwrap();
        }
        let store = Store::open(url).await.unwrap();
        let tx = store.connection.begin().await.unwrap();
        let target = uuid::Uuid::now_v7().as_bytes().to_vec();
        let query = reference_page(
            1,
            7,
            &[target.clone()],
            Some(Expr::tuple([
                Expr::val(target),
                Expr::val(0_i64),
                Expr::val(11_i64),
            ])),
        );
        let plan = query_dsl::explain(&tx, &query).await.unwrap().join("\n");
        assert!(plan.contains("weft_item_eav_ref_lookup"), "{plan}");
        assert!(
            plan.contains("property_id") && plan.contains("target_id"),
            "{plan}"
        );
        println!("{plan}");
        tx.rollback().await.unwrap();
        store.close().await.unwrap();
    }

    #[tokio::test]
    async fn sqlite_reference_dependencies_seek_reverse_index() {
        contract("sqlite::memory:").await;
    }

    #[cfg(feature = "postgres")]
    #[tokio::test]
    #[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL database"]
    async fn postgres_reference_dependencies_seek_reverse_index() {
        contract(&std::env::var("WEFT_TEST_DATABASE_URL").unwrap()).await;
    }
}
