//! Admission bounds the raw tree before normalization, cloning or SQL construction.
use super::*;

pub(super) const MAX_BINDINGS: usize = 900;

use query_dsl::canonical_set;
use selection_queries::validate::path;

fn filter(filter: &mut ItemFilter) -> ItemResult<()> {
    filter.types = crdt::canonical_types(&filter.types).map_err(|_| ItemError::InvalidPage)?;
    for property in &mut filter.properties {
        path(&property.path)?;
        graph_index::scalar_key(&property.value)?;
        if matches!(property.value, ItemScalar::Null | ItemScalar::Bool(_))
            && property.operator != ItemPropertyOperator::Eq
        {
            return Err(ItemError::InvalidPage);
        }
        property.value = match property.value {
            ItemScalar::Unsigned(value) if value <= i64::MAX as u64 => {
                ItemScalar::Integer(value as i64)
            }
            ItemScalar::Float(0.0) => ItemScalar::Float(0.0),
            ref value => value.clone(),
        };
    }
    canonical_set(&mut filter.properties)
}

fn identifier(value: &str) -> ItemResult<()> {
    if crdt::identifier(value).map_err(|_| ItemError::InvalidPage)? != value {
        return Err(ItemError::InvalidPage);
    }
    Ok(())
}
fn ids(ids: &mut Vec<String>) -> ItemResult<()> {
    for id in ids.iter() {
        crdt::node_id(id).map_err(|_| ItemError::InvalidPage)?;
    }
    ids.sort();
    ids.dedup();
    Ok(())
}
fn scope(scope: &ItemQueryScope) -> ItemResult<()> {
    match scope {
        ItemQueryScope::All => {}
        ItemQueryScope::Roots { relation } => identifier(relation)?,
        ItemQueryScope::Children { parent, relation } => {
            crdt::node_id(parent).map_err(|_| ItemError::InvalidPage)?;
            identifier(relation)?;
        }
        ItemQueryScope::Parents { child, relation } => {
            crdt::node_id(child).map_err(|_| ItemError::InvalidPage)?;
            identifier(relation)?;
        }
        ItemQueryScope::Reachable {
            root,
            relation,
            depth,
            ..
        } => {
            crdt::node_id(root).map_err(|_| ItemError::InvalidPage)?;
            identifier(relation)?;
            if matches!(depth, ItemQueryDepth::UpTo { hops } if *hops > 64) {
                return Err(ItemError::InvalidPage);
            }
        }
    }
    Ok(())
}

// Stop at the first excessive level/node; even a deeply nested Rust request is
// rejected before recursive serde/clone. Edge and target branches share budgets.
fn budget(query: &ItemQuery) -> ItemResult<()> {
    selection_queries::validate::Budget::default().item(&query.predicate)
}

fn edge(value: &mut ItemEdgePredicate) -> ItemResult<()> {
    match value {
        ItemEdgePredicate::And { predicates } | ItemEdgePredicate::Or { predicates } => {
            for predicate in predicates.iter_mut() {
                edge(predicate)?;
            }
            canonical_set(predicates)?;
        }
        ItemEdgePredicate::Not { predicate } => edge(predicate)?,
        ItemEdgePredicate::Filter { filter: value } => filter(value)?,
        ItemEdgePredicate::PropertyState { property, .. } => identifier(property)?,
    }
    Ok(())
}
fn predicate(value: &mut ItemPredicate, has_edge: bool) -> ItemResult<()> {
    match value {
        ItemPredicate::And { predicates } | ItemPredicate::Or { predicates } => {
            for value in predicates.iter_mut() {
                predicate(value, has_edge)?;
            }
            canonical_set(predicates)?;
        }
        ItemPredicate::Not { predicate: value } => predicate(value, has_edge)?,
        ItemPredicate::Filter { filter: value } => filter(value)?,
        ItemPredicate::Ids { ids: value } => ids(value)?,
        ItemPredicate::Title { value, prefix } => {
            if value.len() > MAX_ITEM_TITLE_BYTES
                || value.contains('\0')
                || (*prefix && value.is_empty())
            {
                return Err(ItemError::InvalidPage);
            }
        }
        ItemPredicate::FileHash { value, prefix } => {
            if value.is_empty()
                || value.len() > 64
                || (!*prefix && value.len() != 64)
                || !value
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            {
                return Err(ItemError::InvalidPage);
            }
        }
        ItemPredicate::PathLeaf {
            path: value_path,
            value,
            prefix,
        } => {
            path(value_path)?;
            if value.contains(['\0', '/']) || (*prefix && value.is_empty()) {
                return Err(ItemError::InvalidPage);
            }
        }
        ItemPredicate::PropertyState { property, .. } => identifier(property)?,
        ItemPredicate::Scope { scope: value } => scope(value)?,
        ItemPredicate::ScopeEdge { predicate } => {
            if !has_edge {
                return Err(ItemError::InvalidPage);
            }
            edge(predicate)?;
        }
        ItemPredicate::Relation { filter: value } => {
            identifier(&value.relation)?;
            ids(&mut value.targets)?;
            edge(&mut value.edge_predicate)?;
        }
        ItemPredicate::Exists {
            relation,
            edge_predicate,
            target_predicate,
            ..
        } => {
            identifier(relation)?;
            edge(edge_predicate)?;
            predicate(target_predicate, false)?;
        }
    }
    Ok(())
}

pub(super) fn query(query: &ItemQuery) -> ItemResult<ItemQuery> {
    budget(query)?;
    transport::bounded_json(query, MAX_ITEM_COMMAND_BYTES).map_err(|_| ItemError::InvalidPage)?;
    scope(&query.scope)?;
    let has_edge = matches!(
        query.scope,
        ItemQueryScope::Children { .. } | ItemQueryScope::Parents { .. }
    );
    if query.order.len() > 4 || (has_edge && !query.order.is_empty()) {
        return Err(ItemError::InvalidPage);
    }
    for (index, order) in query.order.iter().enumerate() {
        if let ItemQueryOrder::Time { path: value, .. } = order {
            path(value)?;
        }
        if query.order[..index]
            .iter()
            .any(|other| match (other, order) {
                (ItemQueryOrder::Title { .. }, ItemQueryOrder::Title { .. })
                | (ItemQueryOrder::Shuffle { .. }, ItemQueryOrder::Shuffle { .. }) => true,
                (ItemQueryOrder::Time { path: a, .. }, ItemQueryOrder::Time { path: b, .. }) => {
                    a == b
                }
                _ => false,
            })
        {
            return Err(ItemError::InvalidPage);
        }
    }
    let mut query = query.clone();
    predicate(&mut query.predicate, has_edge)?;
    budget(&query)?;
    Ok(query)
}

pub(super) fn fingerprint(key: &ItemSpaceKey, query: &ItemQuery) -> ItemResult<String> {
    query_dsl::fingerprint(&("weft-item-query-v4", "weft-item-shuffle-v2", key, query))
}
