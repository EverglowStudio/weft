//! Snapshot-bound hydration uses two ID batches, never body or graph loading.
use super::{
    crdt,
    query_source::{QuerySource, QueryTable},
    transport, *,
};
use crate::{Store, repository::db};
use sea_orm::{
    ConnectionTrait, DatabaseTransaction, QueryResult,
    sea_query::{Alias, Cond, Expr, ExprTrait, JoinType, Query, SelectStatement},
};
use serde::Serialize;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

fn col(table: &str, column: &str) -> Expr {
    Expr::col((Alias::new(table), Alias::new(column)))
}

fn owner_query(
    input: &QuerySource,
    key: &ItemSpaceKey,
    ids: &BTreeSet<&str>,
    edge: bool,
) -> ItemResult<SelectStatement> {
    let (table, id) = if edge {
        (QueryTable::Edge, "edge_id")
    } else {
        (QueryTable::Item, "item_id")
    };
    let mut query = Query::select();
    query
        .expr_as(col("o", id), Alias::new("owner_id"))
        .column((Alias::new("o"), Alias::new("alive")))
        .column((Alias::new("o"), Alias::new("properties")))
        .from(input.table_as(table, "o"))
        .cond_where(input.scope(key, "o"))
        .and_where(
            col("o", id).is_in(
                ids.iter()
                    .map(|id| physical_keys::uuid_bytes(id))
                    .collect::<ItemResult<Vec<_>>>()?,
            ),
        );
    if edge {
        // Endpoint rows contribute only visibility; their properties are never read.
        for (alias, endpoint) in [("p", "parent_id"), ("c", "child_id")] {
            query.join(
                JoinType::InnerJoin,
                input.table_as(QueryTable::Item, alias),
                Cond::all()
                    .add(physical_keys::same_space(alias, "o"))
                    .add(col(alias, "item_id").eq(col("o", endpoint)))
                    .add(col(alias, "alive").eq(true)),
            );
        }
    }
    Ok(query)
}

async fn read_owners(
    input: &QuerySource,
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    ids: &BTreeSet<&str>,
    edge: bool,
    values: &mut BTreeMap<ItemPropertyOwner, Value>,
) -> ItemResult<()> {
    if ids.is_empty() {
        return Ok(());
    }
    let rows = db!(tx.query_all(&owner_query(input, key, ids, edge)?))?;
    if rows.len() != ids.len() {
        return Err(ItemError::NotFound);
    }
    for row in rows {
        if !row.try_get::<bool>("", "alive")? {
            return Err(ItemError::NotFound);
        }
        let id = physical_keys::uuid_result(&row, "", "owner_id")?;
        let value = properties(&row)?;
        let owner = if edge {
            ItemPropertyOwner::Edge { id }
        } else {
            ItemPropertyOwner::Item { id }
        };
        values.insert(owner, value);
    }
    Ok(())
}

fn properties(row: &QueryResult) -> ItemResult<Value> {
    let raw: String = row.try_get("", "properties")?;
    if raw.len() > MAX_ITEM_PROPERTIES_BYTES {
        return Err(ItemError::Schema);
    }
    let value: Value = serde_json::from_str(&raw).map_err(|_| ItemError::Schema)?;
    if !value.is_object() {
        return Err(ItemError::Schema);
    }
    Ok(value)
}

fn at_path<'a>(root: &'a Value, path: &[String]) -> Option<&'a Value> {
    path.iter()
        .try_fold(root, |value, key| value.as_object()?.get(key))
}

fn charge(value: &impl Serialize, remaining: &mut usize, separator: bool) -> ItemResult<()> {
    *remaining = remaining
        .checked_sub(usize::from(separator))
        .ok_or(ItemError::Capacity)?;
    *remaining -= transport::bounded_json(value, *remaining)?.len();
    Ok(())
}

// Both owner batches and already selected Item rows use identical projection
// order, missing/null semantics and incremental response-byte accounting.
struct Projection {
    page: ItemPropertiesPage,
    remaining: usize,
}

impl Projection {
    fn new(version: ItemReadVersion, capacity: usize) -> ItemResult<Self> {
        let page = ItemPropertiesPage {
            version,
            entries: Vec::with_capacity(capacity),
        };
        let mut remaining = MAX_ITEM_PROPERTY_READ_BYTES;
        charge(&page, &mut remaining, false)?;
        Ok(Self { page, remaining })
    }

    fn push(
        &mut self,
        owner: ItemPropertyOwner,
        root: &Value,
        paths: &[Vec<String>],
    ) -> ItemResult<()> {
        let mut entry = ItemPropertyEntry {
            owner,
            values: Vec::with_capacity(paths.len()),
        };
        charge(&entry, &mut self.remaining, !self.page.entries.is_empty())?;
        for path in paths {
            let value = ItemPropertyReadValue {
                path: path.clone(),
                value: at_path(root, path).cloned(),
            };
            charge(&value, &mut self.remaining, !entry.values.is_empty())?;
            entry.values.push(value);
        }
        self.page.entries.push(entry);
        Ok(())
    }
}

/// Project properties carried only by the returned page's live Item rows.
/// The caller supplies its resolved version and removes the lookahead row.
pub(super) fn from_item_rows(
    version: ItemReadVersion,
    paths: &[Vec<String>],
    rows: &[QueryResult],
) -> ItemResult<ItemPropertiesPage> {
    let mut projection = Projection::new(version, rows.len())?;
    for row in rows {
        if !row.try_get::<bool>("", "alive")? {
            return Err(ItemError::NotFound);
        }
        let owner = ItemPropertyOwner::Item {
            id: physical_keys::uuid_result(row, "", "item_id")?,
        };
        projection.push(owner, &properties(row)?, paths)?;
    }
    Ok(projection.page)
}

/// Hydrate on the caller's admitted snapshot without opening another transaction
/// or resolving its Current/Retained source again.
pub(super) async fn read_at(
    input: &QuerySource,
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    request: &ItemPropertyReadRequest,
) -> ItemResult<ItemPropertiesPage> {
    let version = input.version().clone();
    if version != request.expected {
        return Err(ItemError::StaleVersion);
    }
    let mut items = BTreeSet::new();
    let mut edges = BTreeSet::new();
    for owner in &request.owners {
        match owner {
            ItemPropertyOwner::Item { id } => {
                items.insert(id.as_str());
            }
            ItemPropertyOwner::Edge { id } => {
                edges.insert(id.as_str());
            }
        }
    }
    let mut owners = BTreeMap::new();
    read_owners(input, tx, key, &items, false, &mut owners).await?;
    read_owners(input, tx, key, &edges, true, &mut owners).await?;
    let mut projection = Projection::new(version, request.owners.len())?;
    for owner in &request.owners {
        let root = owners.get(owner).ok_or(ItemError::NotFound)?;
        projection.push(owner.clone(), root, &request.paths)?;
    }
    Ok(projection.page)
}

impl Store {
    /// Read exact owners at one publication generation. Stale selections must be
    /// refreshed, never hydrated into a later visible generation by the caller.
    pub async fn item_properties(
        &self,
        key: &ItemSpaceKey,
        request: &ItemPropertyReadRequest,
    ) -> ItemResult<ItemPropertiesPage> {
        self.item_properties_at(key, &ItemReadPoint::Current, request)
            .await
    }

    pub async fn item_properties_at(
        &self,
        key: &ItemSpaceKey,
        point: &ItemReadPoint,
        request: &ItemPropertyReadRequest,
    ) -> ItemResult<ItemPropertiesPage> {
        crdt::validate_key(key)?;
        request.validate()?;
        let tx = self.item_query_snapshot().await?;
        let result = async {
            let input = QuerySource::resolve(&tx, key, point).await?;
            read_at(&input, &tx, key, request).await
        }
        .await;
        // Explicit rollback also closes failed reads on the synchronous OPFS path.
        match result {
            Ok(page) => {
                db!(tx.commit())?;
                Ok(page)
            }
            Err(error) => {
                db!(tx.rollback())?;
                Err(error)
            }
        }
    }
}
