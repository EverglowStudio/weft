//! Page-bounded schema validation shared by incremental projection and raw rebuild.
use super::*;
use crate::items::physical_keys::{OwnerKey, OwnerKind};
use sea_orm::QueryResult;
use std::collections::HashMap;

#[derive(Clone, Copy)]
pub(super) enum IssueMode {
    Reconcile { reject_new: bool },
    // Rebuild clears the space's issue projection before visiting each owner once.
    Cleared,
}

pub(in crate::items) struct Relation {
    pub name: String,
    pub source: String,
    pub target: String,
}

pub(in crate::items) struct Owner {
    pub id: String,
    pub(in crate::items) key: OwnerKey,
    pub alive: bool,
    pub types: Vec<String>,
    pub(in crate::items) properties: ItemProperties,
    pub relation: Option<Relation>,
    pub(in crate::items) is_new: bool,
}

pub(in crate::items) struct Endpoint {
    pub alive: bool,
    pub types: Vec<String>,
}

pub(in crate::items) struct EndpointView<'a> {
    pub alive: bool,
    pub types: &'a [String],
}

pub(in crate::items) trait EndpointLookup {
    fn lookup_endpoint(&self, id: &str) -> Option<EndpointView<'_>>;
}

pub(in crate::items) fn compute_owner_issues(
    owner_id: &str,
    alive: bool,
    types: &[String],
    properties: &ItemProperties,
    relation: Option<(&str, &str, &str)>,
    endpoints: &impl EndpointLookup,
    reg: &Registry,
) -> ItemResult<Vec<(Vec<u8>, String)>> {
    let mut issues = Issues::new();
    if !alive {
        return Ok(Vec::new());
    }
    if relation.is_none() {
        issues.extend(
            reg.definition_issues
                .get(owner_id)
                .into_iter()
                .flatten()
                .cloned(),
        );
    }
    for type_id in types {
        if let Some(selected) = reg.types.get(type_id) {
            ready(selected, &mut issues);
        }
    }
    for (name, value) in properties {
        if name == SCHEMA_DEFINITION_PROPERTY {
            continue;
        }
        let Some(selected) = reg.properties.get(name) else {
            continue;
        };
        let Some(Rule::Property(rule)) = ready(selected, &mut issues) else {
            continue;
        };
        let Some(values) = members(rule, value) else {
            issues.insert((selected.id.clone(), ItemSchemaIssueCode::Cardinality));
            continue;
        };
        for value in values {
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
                match endpoints.lookup_endpoint(id) {
                    Some(row) if row.alive => {
                        if !rule.ref_types.iter().all(|r| row.types.contains(r)) {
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
    if let Some((relation_name, source_id, target_id)) = relation
        && let Some(selected) = reg.relations.get(relation_name)
    {
        let source = endpoints
            .lookup_endpoint(source_id)
            .ok_or(ItemError::Schema)?;
        let target = endpoints
            .lookup_endpoint(target_id)
            .ok_or(ItemError::Schema)?;
        if source.alive
            && target.alive
            && let Some(Rule::Relation(rule)) = ready(selected, &mut issues)
        {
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
                if !required.iter().all(|r| item.types.contains(r)) {
                    issues.insert((selected.id.clone(), code));
                }
            }
        }
    }
    issues
        .into_iter()
        .map(|(schema, code)| Ok((physical_keys::uuid_bytes(&schema)?, code_text(code)?)))
        .collect()
}

struct EndpointSet<'a> {
    known: &'a HashMap<uuid::Uuid, Endpoint>,
    fetched: HashMap<uuid::Uuid, Endpoint>,
}

impl<'a> EndpointSet<'a> {
    fn get(&self, id: &str) -> Option<&Endpoint> {
        let uuid = crdt::node_id(id).ok()?;
        self.fetched.get(&uuid).or_else(|| self.known.get(&uuid))
    }
}

type Issues = BTreeSet<(String, ItemSchemaIssueCode)>;

pub(super) fn owner_table(kind: &str) -> ItemResult<(&'static str, &'static str)> {
    match kind {
        "item" => Ok(("weft_item", "item_id")),
        "edge" => Ok(("weft_item_edge", "edge_id")),
        _ => Err(ItemError::Schema),
    }
}

pub(super) fn owner_query(key: &ItemSpaceKey, kind: &str) -> ItemResult<SelectStatement> {
    let (table, id) = owner_table(kind)?;
    let mut query = Query::select();
    query
        .expr_as(col(table, id), Alias::new("owner_id"))
        .column((Alias::new(table), Alias::new("local_id")))
        .columns(["alive", "types", "properties"].map(Alias::new))
        .from(Alias::new(table));
    if kind == "edge" {
        query
            .columns(["parent_id", "child_id"].map(Alias::new))
            .expr_as(
                physical_keys::name_value(col(table, "relation_id")),
                Alias::new("relation"),
            );
    }
    scope(&mut query, table, key);
    Ok(query)
}

pub(super) fn owner_rows(rows: Vec<QueryResult>, kind: &str) -> ItemResult<Vec<Owner>> {
    let kind = match kind {
        "item" => OwnerKind::Item,
        "edge" => OwnerKind::Edge,
        _ => return Err(ItemError::Schema),
    };
    rows.into_iter()
        .map(|row| {
            let local_id: i64 = row.try_get("", "local_id")?;
            if local_id <= 0 {
                return Err(ItemError::Schema);
            }
            let key = match kind {
                OwnerKind::Item => OwnerKey::Item(local_id),
                OwnerKind::Edge => OwnerKey::Edge(local_id),
            };
            let alive = row.try_get("", "alive")?;
            let types_raw: String = row.try_get("", "types")?;
            Ok(Owner {
                id: physical_keys::uuid_result(&row, "", "owner_id")?,
                key,
                alive,
                types: serde_json::from_str(&types_raw).map_err(|_| ItemError::Schema)?,
                properties: serde_json::from_str(&row.try_get::<String>("", "properties")?)
                    .map_err(|_| ItemError::Schema)?,
                relation: if kind == OwnerKind::Edge {
                    Some(Relation {
                        name: row.try_get("", "relation")?,
                        source: physical_keys::uuid_result(&row, "", "parent_id")?,
                        target: physical_keys::uuid_result(&row, "", "child_id")?,
                    })
                } else {
                    None
                },
                is_new: false,
            })
        })
        .collect()
}

fn members<'a>(
    rule: &ItemPropertyDefinition,
    value: &'a serde_json::Value,
) -> Option<&'a [serde_json::Value]> {
    match rule.cardinality {
        ItemSchemaCardinality::One => Some(std::slice::from_ref(value)),
        ItemSchemaCardinality::Many => value.as_array().map(Vec::as_slice),
    }
}

async fn endpoints<'a>(
    tx: &DatabaseTransaction,
    space_id: Option<i64>,
    key: &ItemSpaceKey,
    owners: &[&Owner],
    reg: &Registry,
    known: &'a HashMap<uuid::Uuid, Endpoint>,
) -> ItemResult<EndpointSet<'a>> {
    // This set lives for one owner page only. Ref fanout is bounded by each
    // owner's existing property-byte limit; SQL parameters are bounded below.
    let mut missing = BTreeSet::new();
    for owner in owners.iter().filter(|owner| owner.alive) {
        if let Some(relation) = &owner.relation
            && reg.relations.contains_key(&relation.name)
        {
            let source = crdt::node_id(&relation.source)?;
            if !known.contains_key(&source) {
                missing.insert(source);
            }
            let target = crdt::node_id(&relation.target)?;
            if !known.contains_key(&target) {
                missing.insert(target);
            }
        }
        for (name, value) in &owner.properties {
            if name == SCHEMA_DEFINITION_PROPERTY {
                continue;
            }
            let Some(selected) = reg.properties.get(name).filter(|s| s.active) else {
                continue;
            };
            let Some(Rule::Property(rule)) = &selected.rule else {
                continue;
            };
            if rule.value_type != ItemSchemaValueType::Ref {
                continue;
            }
            for value in members(rule, value).into_iter().flatten() {
                if let Some(id) = value.as_str()
                    && let Ok(uuid) = crdt::node_id(id)
                    && !known.contains_key(&uuid)
                {
                    missing.insert(uuid);
                }
            }
        }
    }
    let mut fetched = HashMap::new();
    if !missing.is_empty() {
        let space_filter = match space_id {
            Some(id) => Expr::val(id),
            None => physical_keys::space_expr(key),
        };
        let ids: Vec<_> = missing.into_iter().collect();
        for ids in ids.chunks(MAX_ITEM_PAGE as usize) {
            let rows = db!(item::Entity::find()
                .select_only()
                .columns([
                    item::Column::ItemId,
                    item::Column::Alive,
                    item::Column::Types
                ])
                .filter(item::Column::SpaceId.into_expr().eq(space_filter.clone()))
                .filter(item::Column::ItemId.is_in(ids.iter().map(|id| id.as_bytes().to_vec())))
                .into_tuple::<(Vec<u8>, bool, String)>()
                .all(tx))?;
            for (id, alive, types_raw) in rows {
                let uuid = uuid::Uuid::from_slice(&id).map_err(|_| ItemError::Schema)?;
                let types = serde_json::from_str(&types_raw).map_err(|_| ItemError::Schema)?;
                fetched.insert(uuid, Endpoint { alive, types });
            }
        }
    }
    Ok(EndpointSet { known, fetched })
}

async fn multiple_relations(
    tx: &DatabaseTransaction,
    space_id: Option<i64>,
    key: &ItemSpaceKey,
    owners: &[&Owner],
    endpoints: &EndpointSet<'_>,
    reg: &Registry,
) -> ItemResult<BTreeSet<(String, String)>> {
    let mut sources = BTreeSet::new();
    for owner in owners.iter().filter(|owner| owner.alive) {
        let Some(relation) = &owner.relation else {
            continue;
        };
        let Some(selected) = reg.relations.get(&relation.name).filter(|s| s.active) else {
            continue;
        };
        if matches!(&selected.rule, Some(Rule::Relation(rule)) if rule.cardinality == ItemSchemaCardinality::One)
            && endpoints.get(&relation.source).is_some_and(|v| v.alive)
            && endpoints.get(&relation.target).is_some_and(|v| v.alive)
        {
            sources.insert((&relation.source, &relation.name));
        }
    }
    let mut multiple = BTreeSet::new();
    if sources.is_empty() {
        return Ok(multiple);
    }
    let space_filter = match space_id {
        Some(id) => Expr::val(id),
        None => physical_keys::space_expr(key),
    };
    for (source, relation) in sources {
        // A live source is already established. Only live targets count, and
        // two visible edges suffice even when a source has many hidden edges.
        let visible_target = Query::select()
            .expr(Expr::val(1))
            .from_as(item::Entity, Alias::new("target"))
            .and_where(physical_keys::same_space("target", "weft_item_edge"))
            .and_where(col("target", "local_id").eq(col("weft_item_edge", "child_key")))
            .and_where(col("target", "alive").eq(true))
            .to_owned();
        let count = db!(edge::Entity::find()
            .select_only()
            .column(edge::Column::EdgeId)
            .filter(edge::Column::SpaceId.into_expr().eq(space_filter.clone()))
            .filter(
                edge::Column::ParentKey
                    .into_expr()
                    .eq(physical_keys::item_key(
                        space_filter.clone(),
                        physical_keys::uuid_bytes(source)?
                    ))
            )
            .filter(
                edge::Column::RelationId
                    .into_expr()
                    .eq(physical_keys::name_expr(space_filter.clone(), relation))
            )
            .filter(edge::Column::Alive.eq(true))
            .filter(Expr::exists(visible_target))
            .limit(2)
            .into_tuple::<Vec<u8>>()
            .all(tx))?
        .len();
        if count > 1 {
            multiple.insert((source.clone(), relation.clone()));
        }
    }
    Ok(multiple)
}

fn has_types(values: &[String], required: &[String]) -> bool {
    required.iter().all(|r| values.contains(r))
}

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

fn property_issues(
    values: &ItemProperties,
    endpoints: &EndpointSet<'_>,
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
        let Some(values) = members(rule, value) else {
            issues.insert((selected.id.clone(), ItemSchemaIssueCode::Cardinality));
            continue;
        };
        for value in values {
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
                match endpoints.get(id) {
                    Some(row) if row.alive => {
                        if !has_types(&row.types, &rule.ref_types) {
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

fn relation_issues(
    relation: &Relation,
    endpoints: &EndpointSet<'_>,
    multiple: &BTreeSet<(String, String)>,
    reg: &Registry,
    issues: &mut Issues,
) -> ItemResult<()> {
    let Some(selected) = reg.relations.get(&relation.name) else {
        return Ok(());
    };
    let source = endpoints.get(&relation.source).ok_or(ItemError::Schema)?;
    let target = endpoints.get(&relation.target).ok_or(ItemError::Schema)?;
    // Canonical endpoint tombstones hide a relation without deleting its facts.
    // Its schema applies again when both endpoints become query-visible.
    if !source.alive || !target.alive {
        return Ok(());
    }
    let Some(Rule::Relation(rule)) = ready(selected, issues) else {
        return Ok(());
    };
    for (item, required, code) in [
        (source, &rule.source_types, ItemSchemaIssueCode::SourceTypes),
        (target, &rule.target_types, ItemSchemaIssueCode::TargetTypes),
    ] {
        if !has_types(&item.types, required) {
            issues.insert((selected.id.clone(), code));
        }
    }
    if rule.cardinality == ItemSchemaCardinality::One
        && multiple.contains(&(relation.source.clone(), relation.name.clone()))
    {
        issues.insert((selected.id.clone(), ItemSchemaIssueCode::Cardinality));
    }
    Ok(())
}

fn owner_issues(
    owner: &Owner,
    endpoints: &EndpointSet<'_>,
    multiple: &BTreeSet<(String, String)>,
    reg: &Registry,
) -> ItemResult<Issues> {
    let mut issues = Issues::new();
    if !owner.alive {
        return Ok(issues);
    }
    if owner.relation.is_none() {
        issues.extend(
            reg.definition_issues
                .get(&owner.id)
                .into_iter()
                .flatten()
                .cloned(),
        );
    }
    for type_id in &owner.types {
        if let Some(selected) = reg.types.get(type_id) {
            ready(selected, &mut issues);
        }
    }
    property_issues(&owner.properties, endpoints, reg, &mut issues)?;
    if let Some(relation) = &owner.relation {
        relation_issues(relation, endpoints, multiple, reg, &mut issues)?;
    }
    Ok(issues)
}

pub(super) async fn validate_page(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    kind: &str,
    owners: &[Owner],
    reg: &Registry,
    mode: IssueMode,
) -> ItemResult<()> {
    let refs: Vec<&Owner> = owners.iter().collect();
    let empty_known = HashMap::new();
    validate_page_refs(tx, key, None, kind, &refs, reg, mode, &empty_known).await
}

#[expect(
    clippy::too_many_arguments,
    reason = "Known endpoints and the space key belong to this transaction."
)]
pub(super) async fn validate_page_refs(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    space_id: Option<i64>,
    kind: &str,
    owners: &[&Owner],
    reg: &Registry,
    mode: IssueMode,
    known_endpoints: &HashMap<uuid::Uuid, Endpoint>,
) -> ItemResult<()> {
    if owners.is_empty() {
        return Ok(());
    }
    if owners.len() > MAX_ITEM_PAGE as usize {
        return Err(ItemError::Capacity);
    }
    let endpoints = endpoints(tx, space_id, key, owners, reg, known_endpoints).await?;
    let multiple = multiple_relations(tx, space_id, key, owners, &endpoints, reg).await?;
    let mut existing: BTreeMap<String, BTreeSet<(String, String)>> = BTreeMap::new();
    if matches!(mode, IssueMode::Reconcile { .. }) {
        let check_existing = owners
            .iter()
            .filter(|owner| !owner.is_new)
            .map(|owner| physical_keys::uuid_bytes(&owner.id))
            .collect::<ItemResult<Vec<_>>>()?;
        if !check_existing.is_empty() {
            let space_filter = match space_id {
                Some(id) => Expr::val(id),
                None => physical_keys::space_expr(key),
            };
            let rows = db!(issue::Entity::find()
                .filter(issue::Column::SpaceId.into_expr().eq(space_filter))
                .filter(issue::Column::OwnerKind.eq(kind))
                .filter(issue::Column::OwnerId.is_in(check_existing))
                .all(tx))?;
            for row in rows {
                existing
                    .entry(physical_keys::uuid_string(&row.owner_id)?)
                    .or_default()
                    .insert((physical_keys::uuid_string(&row.schema_id)?, row.code));
            }
        }
    }
    let mut replaced = Vec::new();
    let mut updates = Vec::new();
    for &owner in owners {
        let issues = owner_issues(owner, &endpoints, &multiple, reg)?;
        let before = existing.remove(&owner.id).unwrap_or_default();
        if matches!(mode, IssueMode::Reconcile { reject_new: true }) {
            let prior = before
                .iter()
                .map(|(schema, code)| Ok((schema.clone(), parse_code(code)?)))
                .collect::<ItemResult<Issues>>()?;
            if !issues.is_subset(&prior) {
                return Err(ItemError::SchemaViolation);
            }
        }
        let after = issues
            .into_iter()
            .map(|(schema, code)| Ok((schema, code_text(code)?)))
            .collect::<ItemResult<BTreeSet<_>>>()?;
        if before == after {
            continue;
        }
        if !before.is_empty() {
            replaced.push(physical_keys::uuid_bytes(&owner.id)?);
        }
        updates.push((&owner.id, after));
    }
    if replaced.is_empty() && updates.is_empty() {
        return Ok(());
    }
    let resolved_space_id = match space_id {
        Some(id) => id,
        None => physical_keys::ensure_space(tx, key).await?,
    };
    if !replaced.is_empty() {
        db!(issue::Entity::delete_many()
            .filter(issue::Column::SpaceId.eq(resolved_space_id))
            .filter(issue::Column::OwnerKind.eq(kind))
            .filter(issue::Column::OwnerId.is_in(replaced))
            .exec(tx))?;
    }
    // Five columns per issue keep each write below SQLite's 999-parameter floor.
    let mut batch = Vec::new();
    for (id, issues) in updates {
        for (schema_id, code) in issues {
            batch.push(
                issue::Model {
                    space_id: resolved_space_id,
                    owner_kind: kind.into(),
                    owner_id: physical_keys::uuid_bytes(id)?,
                    schema_id: physical_keys::uuid_bytes(&schema_id)?,
                    code,
                }
                .into_active_model(),
            );
            if batch.len() == MAX_ITEM_PAGE as usize {
                db!(issue::Entity::insert_many(std::mem::take(&mut batch))
                    .exec_without_returning(tx))?;
            }
        }
    }
    if !batch.is_empty() {
        db!(issue::Entity::insert_many(batch).exec_without_returning(tx))?;
    }
    Ok(())
}

pub(super) async fn validate_ids<'a>(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    kind: &str,
    ids: impl Iterator<Item = &'a str>,
    reg: &Registry,
    reject_new: bool,
) -> ItemResult<()> {
    let empty_known = HashMap::new();
    validate_ids_with_known(tx, key, None, kind, ids, reg, reject_new, &empty_known).await
}

#[expect(
    clippy::too_many_arguments,
    reason = "Known endpoints and the space key belong to this transaction."
)]
pub(super) async fn validate_ids_with_known<'a>(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    space_id: Option<i64>,
    kind: &str,
    ids: impl Iterator<Item = &'a str>,
    reg: &Registry,
    reject_new: bool,
    known_endpoints: &HashMap<uuid::Uuid, Endpoint>,
) -> ItemResult<()> {
    let (table, field) = owner_table(kind)?;
    let mut ids = ids.peekable();
    while ids.peek().is_some() {
        let page: Vec<_> = ids.by_ref().take(MAX_ITEM_PAGE as usize).collect();
        let mut query = owner_query(key, kind)?;
        query.and_where(
            col(table, field).is_in(
                page.iter()
                    .map(|id| physical_keys::uuid_bytes(id))
                    .collect::<ItemResult<Vec<_>>>()?,
            ),
        );
        let owners = owner_rows(db!(tx.query_all(&query))?, kind)?;
        if owners.len() != page.len() {
            return Err(ItemError::Schema);
        }
        let refs: Vec<&Owner> = owners.iter().collect();
        validate_page_refs(
            tx,
            key,
            space_id,
            kind,
            &refs,
            reg,
            IssueMode::Reconcile { reject_new },
            known_endpoints,
        )
        .await?;
    }
    Ok(())
}
