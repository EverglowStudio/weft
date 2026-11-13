//! Bounded matching identities, reusable only after SQL validates the read version.
use super::*;
use std::sync::Arc;

const MAX_MATCHES: usize = 4096;
const MAX_QUERIES: usize = 8;

#[derive(Clone, Copy)]
struct Match {
    id: [u8; 16],
    order: [u8; 16],
}

#[derive(Clone)]
enum Cached {
    Complete(Arc<[[u8; 16]]>),
    // Remember overflow for this exact version, so subsequent pages do not
    // repeat admission work before executing the complete SQL path.
    TooLarge,
}

pub(crate) struct QueryPageCache {
    entries: quick_cache::unsync::Cache<[u8; 32], Cached>,
}

impl Default for QueryPageCache {
    fn default() -> Self {
        Self {
            entries: quick_cache::unsync::Cache::new(MAX_QUERIES),
        }
    }
}

impl QueryPageCache {
    fn insert(&mut self, key: [u8; 32], value: Cached) {
        self.entries.insert(key, value);
        // Keep the application boundary explicit even if an eviction policy
        // changes. Only fixed-size keys and at most 4096 fixed-size rows reside
        // in each of eight entries; no properties or response bodies are cached.
        if self.entries.len() > MAX_QUERIES {
            self.entries.clear();
        }
    }
}

fn identity(
    key: &ItemSpaceKey,
    version: &ItemReadVersion,
    query: &ItemQuery,
) -> ItemResult<[u8; 32]> {
    let bytes = serde_json::to_vec(&(key, version, query)).map_err(|_| ItemError::InvalidPage)?;
    Ok(*blake3::hash(&bytes).as_bytes())
}

async fn matching(
    store: &Store,
    tx: &DatabaseTransaction,
    input: &QuerySource,
    key: &ItemSpaceKey,
    query: &ItemQuery,
) -> ItemResult<Option<Arc<[[u8; 16]]>>> {
    let mut membership = query.clone();
    membership.order.clear();
    let identity = identity(key, input.version(), &membership)?;
    // A retained version can switch from current to historical SQL without a
    // logical version change. Admission must use this transaction's query
    // shape on every hit, so eviction or reopening cannot change its budget.
    let selected = combined_matching(input, key, &membership)?;
    let select = Query::select()
        .column((Alias::new("i"), Alias::new("item_id")))
        .from_subquery(selected, Alias::new("i"))
        .limit(MAX_MATCHES as u64 + 1)
        .to_owned();
    require_bindings(tx.get_database_backend(), &select)?;
    let cached = store
        .query_page_cache
        .lock()
        .map_err(|_| ItemError::Schema)?
        .entries
        .get(&identity)
        .cloned();
    if let Some(cached) = cached {
        return Ok(match cached {
            Cached::Complete(rows) => Some(rows),
            Cached::TooLarge => None,
        });
    }
    let rows = db!(tx.query_all(&select))?;
    let cached = if rows.len() > MAX_MATCHES {
        Cached::TooLarge
    } else {
        let rows = rows
            .into_iter()
            .map(|row| {
                row.try_get::<Vec<u8>>("", "item_id")?
                    .try_into()
                    .map_err(|_| ItemError::Schema)
            })
            .collect::<ItemResult<Vec<_>>>()?;
        Cached::Complete(rows.into())
    };
    store
        .query_page_cache
        .lock()
        .map_err(|_| ItemError::Schema)?
        .insert(identity, cached.clone());
    Ok(match cached {
        Cached::Complete(rows) => Some(rows),
        Cached::TooLarge => None,
    })
}

/// The caller must resolve Current/Retained and admit the query's value indexes
/// in this same transaction before calling. Every hit still reads its selected
/// live rows and properties from SQL; the cache contains only matching keys.
pub(super) async fn read(
    store: &Store,
    tx: &DatabaseTransaction,
    input: &QuerySource,
    key: &ItemSpaceKey,
    point: &ItemReadPoint,
    request: &ItemQueryPageRequest,
    query: &ItemQuery,
) -> ItemResult<Option<ItemQueryPage>> {
    let [ItemQueryOrder::Shuffle { seed }] = query.order.as_slice() else {
        return Ok(None);
    };
    let binding = queries::read_point_binding(
        point,
        &(
            "item-query-page-v1",
            normalize::fingerprint(key, query)?,
            &request.paths,
        ),
    )?;
    let cursor = ordering::decode(&request.after, &binding, query)?;
    let Some(identities) = matching(store, tx, input, key, query).await? else {
        return Ok(None);
    };
    // Matching is independent of the random seed. Reuse the established SQLite/
    // PostgreSQL hash contract over at most 4096 UUIDs; no response is cached.
    let seed_hex = format!("{seed:016x}");
    let mut matches = identities
        .iter()
        .map(|id| {
            Ok(Match {
                id: *id,
                order: crate::repository::shuffle::key(seed_hex.as_bytes(), id)
                    .ok_or(ItemError::Schema)?,
            })
        })
        .collect::<ItemResult<Vec<_>>>()?;
    matches.sort_unstable_by_key(|row| (row.order, row.id));
    let start = match cursor.as_ref() {
        Some(cursor) => {
            let after = ordering::shuffle_after(cursor)?;
            matches.partition_point(|row| (row.order, row.id) <= after)
        }
        None => 0,
    };
    let end = (start + request.limit as usize).min(matches.len());
    let selected = &matches[start..end];
    let mut real = Vec::new();
    if !selected.is_empty() {
        let mut select = queries::select_query(input, key, &ItemQueryScope::All, request.limit)?;
        select
            .column((Alias::new("i"), Alias::new("properties")))
            .expr_as(
                ordering::shuffle_key(tx.get_database_backend(), *seed)?,
                Alias::new("query_sort_key_0"),
            )
            // Public UUIDs survive a physical projection rebuild; cached local
            // row numbers would incorrectly couple the cache to allocation.
            .and_where(col("i", "item_id").is_in(selected.iter().map(|row| row.id.to_vec())))
            .clear_order_by()
            .order_by(Alias::new("query_sort_key_0"), Order::Asc)
            .order_by((Alias::new("i"), Alias::new("item_id")), Order::Asc);
        require_bindings(tx.get_database_backend(), &select)?;
        real = db!(tx.query_all(&select))?;
        if real.len() != selected.len() {
            return Err(ItemError::Schema);
        }
        for (row, selected) in real.iter().zip(selected) {
            if row.try_get::<Vec<u8>>("", "item_id")?.as_slice() != selected.id {
                return Err(ItemError::Schema);
            }
        }
    }
    let mut page = ItemList {
        entries: real
            .iter()
            .map(|row| {
                Ok(ItemEntry {
                    item: queries::summary(row)?,
                    edge: None,
                })
            })
            .collect::<ItemResult<Vec<_>>>()?,
        through: request.after.clone(),
        has_more: end < matches.len(),
    };
    if let Some((row, entry)) = real.last().zip(page.entries.last()) {
        page.through = ordering::encode(&binding, query, row, entry)?;
    }
    let version = input.version().clone();
    let properties =
        super::super::property_reads::from_item_rows(version.clone(), &request.paths, &real)?;
    let result = ItemQueryPage {
        page,
        properties: properties.entries,
        total: matches.len() as u64,
        version,
    };
    result.validate()?;
    Ok(Some(result))
}
