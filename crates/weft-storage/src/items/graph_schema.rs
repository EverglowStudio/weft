//! Declarative schema Items and deterministic semantic-conflict projections.
//! Invalid CRDT structure is rejected; semantic conflicts from concurrency remain facts.
use super::{
    crdt,
    entities::{edge, item},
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
use std::collections::{BTreeMap, BTreeSet};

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
    };
    if existing.as_ref() != Some(&model) {
        changes
            .definitions
            .insert((model.kind.clone(), model.name.clone()));
    }
    db!(definition::Entity::insert(model.into_active_model())
        .on_conflict(
            OnConflict::columns([
                definition::Column::AppId,
                definition::Column::WorkspaceId,
                definition::Column::ItemId
            ])
            .update_columns([definition::Column::Active, definition::Column::Definition])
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
async fn registry(tx: &DatabaseTransaction, key: &ItemSpaceKey) -> ItemResult<Registry> {
    let rows = db!(definition::Entity::find()
        .filter(definition::Column::AppId.eq(&key.app_id))
        .filter(definition::Column::WorkspaceId.eq(&key.workspace_id))
        .order_by_asc(definition::Column::ItemId)
        .limit(MAX_DEFINITIONS as u64 + 1)
        .all(tx))?;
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
fn col(table: &str, name: &str) -> Expr {
    Expr::col((Alias::new(table), Alias::new(name)))
}
fn scope(query: &mut SelectStatement, table: &str, key: &ItemSpaceKey) {
    query
        .and_where(col(table, "app_id").eq(&key.app_id))
        .and_where(col(table, "workspace_id").eq(&key.workspace_id));
}
async fn endpoint(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    id: &str,
) -> ItemResult<Option<item::Model>> {
    db!(
        item::Entity::find_by_id((key.app_id.clone(), key.workspace_id.clone(), id.to_owned()))
            .one(tx)
    )
    .map_err(ItemError::from)
}
fn has_types(encoded: &str, required: &[String]) -> ItemResult<bool> {
    let values: Vec<String> = serde_json::from_str(encoded).map_err(|_| ItemError::Schema)?;
    Ok(required.iter().all(|r| values.contains(r)))
}
type Issues = BTreeSet<(String, ItemSchemaIssueCode)>;
fn ready<'a>(selected: &'a Selected, issues: &mut Issues) -> Option<&'a Rule> {
    if !selected.active {
        issues.insert((selected.id.clone(), ItemSchemaIssueCode::MissingDefinition));
        None
    } else if selected.rule.is_none() {
        issues.insert((selected.id.clone(), ItemSchemaIssueCode::InvalidDefinition));
        None
    } else {
        selected.rule.as_ref()
    }
}
async fn property_issues(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    values: &ItemProperties,
    reg: &Registry,
    issues: &mut Issues,
) -> ItemResult<()> {
    for (name, value) in values {
        if name == SCHEMA_DEFINITION_PROPERTY {
            continue;
        }
        let Some(selected) = reg.properties.get(name) else {
            continue;
        };
        let Some(Rule::Property(rule)) = ready(selected, issues) else {
            continue;
        };
        let members: Vec<_> = match rule.cardinality {
            ItemSchemaCardinality::One => vec![value],
            ItemSchemaCardinality::Many => match value.as_array() {
                Some(v) => v.iter().collect(),
                None => {
                    issues.insert((selected.id.clone(), ItemSchemaIssueCode::Cardinality));
                    continue;
                }
            },
        };
        for value in members {
            let valid = match rule.value_type {
                ItemSchemaValueType::Any => true,
                ItemSchemaValueType::Null => value.is_null(),
                ItemSchemaValueType::Bool => value.is_boolean(),
                ItemSchemaValueType::Integer => value.as_i64().is_some(),
                ItemSchemaValueType::Unsigned => value.as_u64().is_some(),
                ItemSchemaValueType::Float => value.is_f64(),
                ItemSchemaValueType::String => value.is_string(),
                ItemSchemaValueType::Object => value.is_object(),
                ItemSchemaValueType::Array => value.is_array(),
                ItemSchemaValueType::Ref => {
                    value.as_str().is_some_and(|s| crdt::node_id(s).is_ok())
                }
            };
            if !valid {
                issues.insert((selected.id.clone(), ItemSchemaIssueCode::ValueType));
                continue;
            }
            if rule.value_type == ItemSchemaValueType::Ref {
                let id = value.as_str().ok_or(ItemError::Schema)?;
                match endpoint(tx, key, id).await? {
                    Some(row) if row.alive => {
                        if !has_types(&row.types, &rule.ref_types)? {
                            issues
                                .insert((selected.id.clone(), ItemSchemaIssueCode::ReferenceTypes));
                        }
                    }
                    _ => {
                        issues.insert((selected.id.clone(), ItemSchemaIssueCode::MissingReference));
                    }
                }
            }
        }
    }
    Ok(())
}
async fn relation_issues(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    row: &edge::Model,
    reg: &Registry,
    issues: &mut Issues,
) -> ItemResult<()> {
    let Some(selected) = reg.relations.get(&row.relation) else {
        return Ok(());
    };
    let source = endpoint(tx, key, &row.parent_id)
        .await?
        .ok_or(ItemError::Schema)?;
    let target = endpoint(tx, key, &row.child_id)
        .await?
        .ok_or(ItemError::Schema)?;
    // Canonical endpoint tombstones hide a relation without deleting its facts.
    // Its schema applies again when both endpoints become query-visible.
    if !source.alive || !target.alive {
        return Ok(());
    }
    let Some(Rule::Relation(rule)) = ready(selected, issues) else {
        return Ok(());
    };
    for (item, required, code) in [
        (
            &source,
            &rule.source_types,
            ItemSchemaIssueCode::SourceTypes,
        ),
        (
            &target,
            &rule.target_types,
            ItemSchemaIssueCode::TargetTypes,
        ),
    ] {
        if !has_types(&item.types, required)? {
            issues.insert((selected.id.clone(), code));
        }
    }
    if rule.cardinality == ItemSchemaCardinality::One {
        // Every candidate has the already-live source above; only live targets
        // contribute to the same visibility predicate as the relation query.
        let visible_target = Query::select()
            .expr(Expr::val(1))
            .from_as(item::Entity, Alias::new("target"))
            .and_where(col("target", "app_id").eq(col("weft_item_edge", "app_id")))
            .and_where(col("target", "workspace_id").eq(col("weft_item_edge", "workspace_id")))
            .and_where(col("target", "item_id").eq(col("weft_item_edge", "child_id")))
            .and_where(col("target", "alive").eq(true))
            .to_owned();
        let count = db!(edge::Entity::find()
            .select_only()
            .column(edge::Column::EdgeId)
            .filter(edge::Column::AppId.eq(&key.app_id))
            .filter(edge::Column::WorkspaceId.eq(&key.workspace_id))
            .filter(edge::Column::ParentId.eq(&row.parent_id))
            .filter(edge::Column::Relation.eq(&row.relation))
            .filter(edge::Column::Alive.eq(true))
            .filter(Expr::exists(visible_target))
            .limit(2)
            .into_tuple::<String>()
            .all(tx))?
        .len();
        if count > 1 {
            issues.insert((selected.id.clone(), ItemSchemaIssueCode::Cardinality));
        }
    }
    Ok(())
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
async fn validate_owner(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    kind: &str,
    id: &str,
    reg: &Registry,
    reject_new: bool,
) -> ItemResult<()> {
    let mut issues = Issues::new();
    if kind == "item" {
        let row = endpoint(tx, key, id).await?.ok_or(ItemError::Schema)?;
        if row.alive {
            issues.extend(reg.definition_issues.get(id).into_iter().flatten().cloned());
            type_issues(&row.types, reg, &mut issues)?;
            let properties =
                serde_json::from_str(&row.properties).map_err(|_| ItemError::Schema)?;
            property_issues(tx, key, &properties, reg, &mut issues).await?;
        }
    } else if kind == "edge" {
        let row = db!(edge::Entity::find_by_id((
            key.app_id.clone(),
            key.workspace_id.clone(),
            id.to_owned()
        ))
        .one(tx))?
        .ok_or(ItemError::Schema)?;
        if row.alive {
            type_issues(&row.types, reg, &mut issues)?;
            let properties =
                serde_json::from_str(&row.properties).map_err(|_| ItemError::Schema)?;
            property_issues(tx, key, &properties, reg, &mut issues).await?;
            relation_issues(tx, key, &row, reg, &mut issues).await?;
        }
    } else {
        return Err(ItemError::Schema);
    }
    let existing = db!(issue::Entity::find()
        .filter(issue::Column::AppId.eq(&key.app_id))
        .filter(issue::Column::WorkspaceId.eq(&key.workspace_id))
        .filter(issue::Column::OwnerKind.eq(kind))
        .filter(issue::Column::OwnerId.eq(id))
        .all(tx))?;
    if reject_new {
        let before = existing
            .iter()
            .map(|v| Ok((v.schema_id.clone(), parse_code(&v.code)?)))
            .collect::<ItemResult<Issues>>()?;
        if !issues.is_subset(&before) {
            return Err(ItemError::SchemaViolation);
        }
    }
    let after = issues
        .iter()
        .map(|(schema, code)| Ok((schema.clone(), code_text(*code)?)))
        .collect::<ItemResult<BTreeSet<_>>>()?;
    let before: BTreeSet<_> = existing
        .into_iter()
        .map(|v| (v.schema_id, v.code))
        .collect();
    if before == after {
        return Ok(());
    }
    db!(issue::Entity::delete_many()
        .filter(issue::Column::AppId.eq(&key.app_id))
        .filter(issue::Column::WorkspaceId.eq(&key.workspace_id))
        .filter(issue::Column::OwnerKind.eq(kind))
        .filter(issue::Column::OwnerId.eq(id))
        .exec(tx))?;
    for (schema_id, code) in after {
        db!(issue::Entity::insert(
            issue::Model {
                app_id: key.app_id.clone(),
                workspace_id: key.workspace_id.clone(),
                owner_kind: kind.into(),
                owner_id: id.into(),
                schema_id,
                code
            }
            .into_active_model()
        )
        .exec_without_returning(tx))?;
    }
    Ok(())
}

fn type_issues(encoded: &str, reg: &Registry, issues: &mut Issues) -> ItemResult<()> {
    let types: Vec<String> = serde_json::from_str(encoded).map_err(|_| ItemError::Schema)?;
    for type_id in types {
        if let Some(selected) = reg.types.get(&type_id) {
            ready(selected, issues);
        }
    }
    Ok(())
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
            for row in rows {
                after = row.try_get("", "owner_id")?;
                validate_owner(tx, key, kind, &after, reg, reject_new).await?;
            }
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
) -> ItemResult<()> {
    let encoded_path = serde_json::to_string(&vec![path]).map_err(|_| ItemError::Schema)?;
    for kind in ["item", "edge"] {
        let mut after = String::new();
        loop {
            let mut q = Query::select();
            q.column((Alias::new("p"), Alias::new("owner_id")))
                .distinct()
                .from_as(Alias::new("weft_item_property"), Alias::new("p"));
            scope(&mut q, "p", key);
            q.and_where(col("p", "owner_kind").eq(kind))
                .and_where(col("p", "path_key").eq(graph_index::value_hash(&encoded_path)))
                .and_where(col("p", "path").eq(&encoded_path))
                .and_where(col("p", "owner_id").gt(&after))
                .order_by((Alias::new("p"), Alias::new("owner_id")), Order::Asc)
                .limit(MAX_ITEM_PAGE as u64);
            if let Some(reference) = reference {
                let (kind, value) = graph_index::scalar_key(&ItemScalar::String(reference.into()))?;
                q.and_where(col("p", "value_kind").eq(kind))
                    .and_where(col("p", "value_hash").eq(graph_index::value_hash(&value)))
                    .and_where(col("p", "value_data").eq(value));
            }
            let rows = db!(tx.query_all(&q))?;
            if rows.is_empty() {
                break;
            }
            for row in rows {
                after = row.try_get("", "owner_id")?;
                validate_owner(tx, key, kind, &after, reg, reject_new).await?;
            }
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
        let mut q = edge::Entity::find()
            .select_only()
            .column(edge::Column::EdgeId)
            .filter(edge::Column::AppId.eq(&key.app_id))
            .filter(edge::Column::WorkspaceId.eq(&key.workspace_id))
            .filter(edge::Column::EdgeId.gt(&after))
            .order_by_asc(edge::Column::EdgeId)
            .limit(MAX_ITEM_PAGE as u64);
        if let Some(relation) = relation {
            q = q.filter(edge::Column::Relation.eq(relation));
        }
        if let Some(source) = source {
            q = q.filter(edge::Column::ParentId.eq(source));
        }
        if let Some(endpoint) = endpoint {
            q = q.filter(
                Cond::any()
                    .add(edge::Column::ParentId.eq(endpoint))
                    .add(edge::Column::ChildId.eq(endpoint)),
            );
        }
        let rows = db!(q.into_tuple::<String>().all(tx))?;
        if rows.is_empty() {
            break;
        }
        for id in rows {
            validate_owner(tx, key, "edge", &id, reg, reject_new).await?;
            after = id;
        }
    }
    Ok(())
}
pub(super) async fn reconcile<'a>(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    changes: impl Iterator<Item = &'a Changes>,
    reject_new: bool,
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
    for id in &all.items {
        validate_owner(tx, key, "item", id, &reg, reject_new).await?;
    }
    for id in &all.edges {
        validate_owner(tx, key, "edge", id, &reg, reject_new).await?;
    }
    if !all.definitions.is_empty() {
        for id in reg.definition_issues.keys() {
            validate_owner(tx, key, "item", id, &reg, reject_new).await?;
        }
    }
    for (kind, name) in all.definitions {
        if kind == "type" {
            type_users(tx, key, &name, &reg, reject_new).await?;
        } else if kind == "property" {
            property_users(tx, key, &name, None, &reg, reject_new).await?;
        } else {
            relation_users(tx, key, Some(&name), None, None, &reg, reject_new).await?;
        }
    }
    for id in all.endpoints {
        for (name, selected) in &reg.properties {
            if matches!(&selected.rule, Some(Rule::Property(rule)) if rule.value_type == ItemSchemaValueType::Ref)
            {
                property_users(tx, key, name, Some(&id), &reg, reject_new).await?;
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
pub(super) async fn rebuild(tx: &DatabaseTransaction, key: &ItemSpaceKey) -> ItemResult<()> {
    let reg = registry(tx, key).await?;
    if reg.types.is_empty() && reg.properties.is_empty() && reg.relations.is_empty() {
        return Ok(());
    }
    for kind in ["item", "edge"] {
        let table = if kind == "item" {
            "weft_item"
        } else {
            "weft_item_edge"
        };
        let field = if kind == "item" { "item_id" } else { "edge_id" };
        let mut after = String::new();
        loop {
            let mut query = Query::select();
            query.column(Alias::new(field)).from(Alias::new(table));
            scope(&mut query, table, key);
            query
                .and_where(col(table, field).gt(&after))
                .order_by(Alias::new(field), Order::Asc)
                .limit(MAX_ITEM_PAGE as u64);
            let rows = db!(tx.query_all(&query))?;
            if rows.is_empty() {
                break;
            }
            for row in rows {
                after = row.try_get("", field)?;
                validate_owner(tx, key, kind, &after, &reg, false).await?;
            }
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
