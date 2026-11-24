//! A public directory/group handle contains a digest, with no native scalar
//! to seek. One compact address per distinct value routes such handles back
//! to the ordered EAV tables. Ordinary equality/range queries never use it.
use super::{
    ItemError, ItemResult, ItemScalar, ItemSpaceKey,
    apply_timing::Phase,
    bulk_insert::{INDEX_LADDER, InsertLadder, build_insert},
    eav, graph_index, physical_keys,
    query_source::{QuerySource, QueryTable},
    retained_inputs,
};
use crate::repository::db;
use sea_orm::{
    ConnectionTrait, DatabaseTransaction, QueryResult,
    sea_query::{Alias, Cond, Expr, ExprTrait, OnConflict, Query, SelectStatement},
};
use std::collections::{BTreeMap, BTreeSet};

pub(super) const NAME: &str = "weft_item_value_route";
pub(super) const KEYS: [&str; 4] = ["space_id", "path_id", "address", "hint"];
pub(super) const COLUMNS: [&str; 6] = [
    "space_id",
    "path_id",
    "address",
    "hint",
    "occurrences",
    "valid_from",
];

static ADD: InsertLadder<6> = InsertLadder::new(INDEX_LADDER, |rows| {
    let mut insert = build_insert(NAME, COLUMNS, rows);
    insert.on_conflict(
        OnConflict::columns(KEYS.map(Alias::new))
            .value(
                Alias::new("occurrences"),
                Expr::col((NAME, "occurrences")).add(Expr::col(("excluded", "occurrences"))),
            )
            .to_owned(),
    );
    insert
});

pub(super) fn digest(bytes: &[u8]) -> blake3::Hash {
    #[cfg(test)]
    if let Ok(Some(hash)) = COLLISIONS.try_with(|collide| collide(bytes)) {
        return hash;
    }
    blake3::hash(bytes)
}
#[cfg(test)]
tokio::task_local! {
    pub(super) static COLLISIONS: fn(&[u8]) -> Option<blake3::Hash>;
}
fn address(bytes: &[u8]) -> ItemResult<i64> {
    let prefix = bytes.get(..8).ok_or(ItemError::InvalidPage)?;
    Ok(i64::from_be_bytes(
        prefix.try_into().map_err(|_| ItemError::InvalidPage)?,
    ))
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct Route {
    path: i64,
    address: i64,
    hint: Vec<u8>,
}

impl Route {
    fn string(path: i64, prefix: &[u8], rest: &[u8]) -> ItemResult<Self> {
        let hash = if rest.is_empty() {
            digest(prefix)
        } else {
            #[cfg(test)]
            if COLLISIONS.try_with(|_| ()).is_ok() {
                let mut full = prefix.to_vec();
                full.extend_from_slice(rest);
                return Ok(Self {
                    path,
                    address: address(digest(&full).as_bytes())?,
                    hint: prefix.to_vec(),
                });
            }
            let mut h = blake3::Hasher::new();
            h.update(prefix);
            h.update(rest);
            h.finalize()
        };
        let n = if rest.is_empty() {
            prefix.len().saturating_sub(1)
        } else {
            64
        };
        Ok(Self {
            path,
            address: address(hash.as_bytes())?,
            hint: prefix[..n].to_vec(),
        })
    }
    fn condition(&self) -> Cond {
        Cond::all()
            .add(Expr::col("path_id").eq(self.path))
            .add(Expr::col("address").eq(self.address))
            .add(Expr::col("hint").eq(self.hint.clone()))
    }
}

#[derive(Default)]
pub(super) struct Routes(BTreeMap<Route, i64>);
impl Routes {
    pub(super) fn record(&mut self, path: i64, prefix: &[u8], rest: &[u8]) -> ItemResult<()> {
        *self
            .0
            .entry(Route::string(path, prefix, rest)?)
            .or_default() += 1;
        Ok(())
    }
    pub(super) async fn add(
        &mut self,
        tx: &DatabaseTransaction,
        space: i64,
        next: i64,
    ) -> ItemResult<()> {
        ADD.execute_owned(
            tx,
            std::mem::take(&mut self.0).into_iter().collect(),
            COLUMNS.len(),
            Phase::IndexPropertyInsert,
            |(r, n), out| {
                out.extend([
                    space.into(),
                    r.path.into(),
                    r.address.into(),
                    r.hint.into(),
                    n.into(),
                    next.into(),
                ]);
            },
        )
        .await
    }
    pub(super) async fn remove(
        tx: &DatabaseTransaction,
        key: &ItemSpaceKey,
        space: i64,
        rows: Vec<QueryResult>,
        retained: bool,
        next: i64,
    ) -> ItemResult<()> {
        let mut routes = Self::default();
        for row in rows {
            routes.record(
                row.try_get("", "path_id")?,
                &row.try_get::<Vec<u8>>("", "value_key")?,
                &row.try_get::<Vec<u8>>("", "value_rest")?,
            )?;
        }
        for (r, n) in routes.0 {
            let condition = r.condition();
            let scope = condition.clone().add(Expr::col("space_id").eq(space));
            let last = Expr::col("occurrences").eq(n);
            if retained {
                retained_inputs::capture(
                    tx,
                    key,
                    QueryTable::ValueRoute,
                    condition.add(last.clone()),
                    next,
                )
                .await?;
            }
            let delete = Query::delete()
                .from_table(NAME)
                .cond_where(scope.clone().add(last))
                .to_owned();
            if db!(tx.execute(&delete))?.rows_affected() == 1 {
                continue;
            }
            let update = Query::update()
                .table(NAME)
                .value("occurrences", Expr::col("occurrences").sub(n))
                .cond_where(scope.clone().add(Expr::col("occurrences").gt(n)))
                .to_owned();
            if db!(tx.execute(&update))?.rows_affected() != 1 {
                return Err(ItemError::Schema);
            }
        }
        Ok(())
    }
}

/// Integers and doubles carry a short address in their existing EAV row; a
/// public hash read only touches the matching native values. A field edit
/// still writes one scalar row and, for a signed integer, one date row.
pub(super) fn numeric_address(value: &ItemScalar) -> ItemResult<i64> {
    let (_, canonical) = graph_index::scalar_key(value)?;
    address(digest(canonical.as_bytes()).as_bytes())
}

pub(super) fn probe(
    input: &QuerySource,
    key: &ItemSpaceKey,
    path: &[String],
    kind: &str,
    hash: &[u8],
) -> ItemResult<SelectStatement> {
    let alias = "hash_route";
    let col = |field| super::query_dsl::col(alias, field);
    let table = match kind {
        "string" => QueryTable::ValueRoute,
        "float" => QueryTable::Real,
        "null" | "bool" | "integer" => QueryTable::Integer,
        _ => return Err(ItemError::InvalidPage),
    };
    let mut q = Query::select();
    q.from(input.table_as(table, alias))
        .cond_where(input.scope(key, alias))
        .and_where(col("path_id").eq(physical_keys::path_expr(input.dictionary_space(key), path)?))
        .and_where(col("address").eq(address(hash)?));
    match table {
        QueryTable::ValueRoute => {
            q.expr(col("hint"));
        }
        QueryTable::Integer => {
            q.distinct().expr(col("value_hi")).expr(col("value_int"));
        }
        QueryTable::Real => {
            q.distinct().expr(col("value_real")).expr_as(
                super::query_dsl::float_data(input.backend(), col("value_real")),
                "data",
            );
        }
        _ => unreachable!(),
    }
    Ok(q)
}

pub(super) async fn values(
    tx: &DatabaseTransaction,
    input: &QuerySource,
    key: &ItemSpaceKey,
    path: &[String],
    kind: &str,
    hash: &[u8],
) -> ItemResult<Vec<Vec<u8>>> {
    let mut exact = BTreeSet::new();
    for row in db!(tx.query_all(&probe(input, key, path, kind, hash)?))? {
        if kind == "string" {
            string_matches(
                tx,
                input,
                key,
                path,
                row.try_get("", "hint")?,
                hash,
                &mut exact,
            )
            .await?;
        } else {
            let scalar = if kind == "float" {
                ItemScalar::Float(row.try_get("", "value_real")?)
            } else {
                eav::int_scalar(row.try_get("", "value_hi")?, row.try_get("", "value_int")?)?
            };
            let (actual, canonical) = graph_index::scalar_key(&scalar)?;
            if actual == kind && digest(canonical.as_bytes()).as_bytes().as_slice() == hash {
                exact.insert(if kind == "float" {
                    row.try_get("", "data")?
                } else {
                    canonical.into_bytes()
                });
            }
        }
    }
    Ok(exact.into_iter().collect())
}

async fn string_matches(
    tx: &DatabaseTransaction,
    input: &QuerySource,
    key: &ItemSpaceKey,
    path: &[String],
    hint: Vec<u8>,
    hash: &[u8],
    exact: &mut BTreeSet<Vec<u8>>,
) -> ItemResult<()> {
    // Leaving one byte out keeps complete short values exclusively in the
    // typed table. At most 256 BLAKE3 checks recover a handle without I/O.
    if hint.len() < 64 {
        if hint.is_empty() && digest(b"").as_bytes().as_slice() == hash {
            exact.insert(vec![]);
        }
        let mut candidate = hint;
        candidate.push(0);
        let last = candidate.len() - 1;
        for byte in 0..=u8::MAX {
            candidate[last] = byte;
            if digest(&candidate).as_bytes().as_slice() == hash
                && std::str::from_utf8(&candidate).is_ok()
            {
                exact.insert(candidate.clone());
            }
        }
        return Ok(());
    }
    if hint.len() != 64 {
        return Err(ItemError::Schema);
    }
    // A physical prefix may have many distinct, long suffixes. Bound memory
    // independently of their aggregate size, using their binary sort order.
    let mut q = Query::select();
    q.distinct()
        .column(("v", "value_rest"))
        .from(input.table_as(QueryTable::String, "v"))
        .cond_where(input.scope(key, "v"))
        .and_where(
            super::query_dsl::col("v", "path_id")
                .eq(physical_keys::path_expr(input.dictionary_space(key), path)?),
        )
        .and_where(super::query_dsl::col("v", "value_key").eq(hint.clone()))
        .order_by(("v", "value_rest"), sea_orm::sea_query::Order::Asc)
        .limit(16);
    let mut last = Vec::new();
    loop {
        let mut page = q.clone();
        page.and_where(super::query_dsl::col("v", "value_rest").gt(last));
        let rows = db!(tx.query_all(&page))?;
        let complete = rows.len() < 16;
        last = Vec::new();
        for row in rows {
            last = row.try_get("", "value_rest")?;
            let mut actual = hint.clone();
            actual.extend_from_slice(&last);
            if digest(&actual).as_bytes().as_slice() == hash {
                exact.insert(actual);
            }
        }
        if complete {
            return Ok(());
        }
    }
}
