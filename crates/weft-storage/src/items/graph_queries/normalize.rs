//! Admission precedes deduplication; query identity uses the normalized conjunction.
use super::*;

pub(super) const MAX_BINDINGS: usize = 900;

fn canonical_set<T: Serialize>(values: &mut Vec<T>) -> ItemResult<()> {
    let mut keyed = values
        .drain(..)
        .map(|value| {
            serde_json::to_vec(&value)
                .map(|key| (key, value))
                .map_err(|_| ItemError::InvalidPage)
        })
        .collect::<ItemResult<Vec<_>>>()?;
    keyed.sort_by(|a, b| a.0.cmp(&b.0));
    keyed.dedup_by(|a, b| a.0 == b.0);
    values.extend(keyed.into_iter().map(|(_, value)| value));
    Ok(())
}

fn path(path: &[String]) -> ItemResult<()> {
    if path.is_empty() || path.len() > 32 {
        return Err(ItemError::InvalidPage);
    }
    Ok(())
}

fn filter(filter: &mut ItemFilter) -> ItemResult<()> {
    filter.types = crdt::normalize_types(&filter.types).map_err(|_| ItemError::InvalidPage)?;
    for property in &mut filter.properties {
        path(&property.path)?;
        graph_index::scalar_key(&property.value)?;
        if matches!(property.value, ItemScalar::Null | ItemScalar::Bool(_))
            && property.operator != ItemPropertyOperator::Eq
        {
            return Err(ItemError::InvalidPage);
        }
        // Signed/unsigned values in the shared range and floating negative zero
        // have identical predicates, so they also have identical cursor identity.
        property.value = match property.value {
            ItemScalar::Unsigned(value) if value <= i64::MAX as u64 => {
                ItemScalar::Integer(value as i64)
            }
            ItemScalar::Float(value) if value == 0.0 => ItemScalar::Float(0.0),
            ref value => value.clone(),
        };
    }
    canonical_set(&mut filter.properties)
}

fn relation(value: &str) -> ItemResult<()> {
    if crdt::identifier(value).map_err(|_| ItemError::InvalidPage)? != value {
        return Err(ItemError::InvalidPage);
    }
    Ok(())
}

pub(super) fn query(query: &ItemQuery) -> ItemResult<ItemQuery> {
    // Bound the original request, including repetitions, before cloning or SQL construction.
    transport::bounded_json(query, MAX_ITEM_COMMAND_BYTES).map_err(|_| ItemError::InvalidPage)?;
    if query.relations.len() > 16
        || query
            .relations
            .iter()
            .map(|clause| clause.targets.len())
            .sum::<usize>()
            > 128
    {
        return Err(ItemError::InvalidPage);
    }
    let mut predicates = 0_usize;
    for filter in [&query.filter, &query.edge_filter]
        .into_iter()
        .chain(query.relations.iter().map(|clause| &clause.edge_filter))
    {
        predicates = predicates
            .saturating_add(filter.types.len())
            .saturating_add(filter.properties.len());
        if filter.properties.len() > 64 {
            return Err(ItemError::InvalidPage);
        }
    }
    if predicates > 128 {
        return Err(ItemError::InvalidPage);
    }
    let has_edge = matches!(
        query.scope,
        ItemQueryScope::Children { .. } | ItemQueryScope::Parents { .. }
    );
    if (!has_edge
        && (!query.edge_filter.types.is_empty() || !query.edge_filter.properties.is_empty()))
        || (has_edge && query.order != ItemQueryOrder::ScopeDefault)
    {
        return Err(ItemError::InvalidPage);
    }
    match &query.scope {
        ItemQueryScope::All => {}
        ItemQueryScope::Roots { relation: value } => relation(value)?,
        ItemQueryScope::Children {
            parent,
            relation: value,
        } => {
            crdt::node_id(parent).map_err(|_| ItemError::InvalidPage)?;
            relation(value)?;
        }
        ItemQueryScope::Parents {
            child,
            relation: value,
        } => {
            crdt::node_id(child).map_err(|_| ItemError::InvalidPage)?;
            relation(value)?;
        }
        ItemQueryScope::Reachable {
            root,
            relation: value,
            depth,
            ..
        } => {
            crdt::node_id(root).map_err(|_| ItemError::InvalidPage)?;
            relation(value)?;
            if matches!(depth, ItemQueryDepth::UpTo { hops } if *hops > 64) {
                return Err(ItemError::InvalidPage);
            }
        }
    }
    if let ItemQueryOrder::Time { path: value, .. } = &query.order {
        path(value)?;
    }
    let mut query = query.clone();
    filter(&mut query.filter)?;
    filter(&mut query.edge_filter)?;
    for clause in &mut query.relations {
        relation(&clause.relation)?;
        for target in &clause.targets {
            crdt::node_id(target).map_err(|_| ItemError::InvalidPage)?;
        }
        clause.targets.sort();
        clause.targets.dedup();
        filter(&mut clause.edge_filter)?;
    }
    canonical_set(&mut query.relations)?;
    Ok(query)
}

pub(super) fn fingerprint(key: &ItemSpaceKey, query: &ItemQuery) -> ItemResult<String> {
    let json = serde_json::to_vec(&("weft-item-query-v2", "weft-item-shuffle-v1", key, query))
        .map_err(|_| ItemError::InvalidPage)?;
    Ok(blake3::hash(&json).to_hex().to_string())
}
