use crate::{
    Cursor, Entry, Error, Page, Result, Store,
    entities::{entry, item},
    types::*,
};
use sea_orm::{
    ColumnTrait, ConnectionTrait, EntityTrait, QueryFilter, QueryResult, QuerySelect,
    sea_query::{
        Alias, Cond, Expr, ExprTrait, JoinType, Order, Query, SelectStatement, SimpleExpr,
    },
};
use std::collections::BTreeMap;

pub(crate) fn col(table: &str, name: &str) -> Expr {
    Expr::col((Alias::new(table), Alias::new(name)))
}

pub(crate) fn visible(parent: Option<&str>, exclude: Option<&str>) -> SelectStatement {
    let mut query = Query::select();
    query.from_as(Alias::new("p03_entry"), Alias::new("e"));
    for name in [
        "id",
        "doc_id",
        "native_id",
        "parent_id",
        "child_id",
        "name",
        "position",
    ] {
        query.column((Alias::new("e"), Alias::new(name)));
    }
    query
        .join_as(
            JoinType::InnerJoin,
            Alias::new("p03_item"),
            Alias::new("p"),
            col("e", "parent_id").eq(col("p", "id")),
        )
        .join_as(
            JoinType::InnerJoin,
            Alias::new("p03_item"),
            Alias::new("c"),
            col("e", "child_id").eq(col("c", "id")),
        )
        .and_where(col("e", "alive").eq(true))
        .and_where(col("p", "alive").eq(true))
        .and_where(col("c", "alive").eq(true));
    if let Some(parent) = parent {
        query.and_where(col("e", "parent_id").eq(parent));
    }
    if let Some(exclude) = exclude {
        query.and_where(col("e", "id").ne(exclude));
    }
    query
}

pub(crate) fn tuple_after(position: &[u8], id: &str, ascending: bool) -> SimpleExpr {
    let p = col("e", "position");
    let i = col("e", "id");
    if ascending {
        Cond::any()
            .add(p.clone().gt(position.to_vec()))
            .add(Cond::all().add(p.eq(position.to_vec())).add(i.gt(id)))
            .into()
    } else {
        Cond::any()
            .add(p.clone().lt(position.to_vec()))
            .add(Cond::all().add(p.eq(position.to_vec())).add(i.lt(id)))
            .into()
    }
}

pub(crate) fn ordered(query: &mut SelectStatement, ascending: bool) {
    let direction = if ascending { Order::Asc } else { Order::Desc };
    query
        .order_by((Alias::new("e"), Alias::new("position")), direction.clone())
        .order_by((Alias::new("e"), Alias::new("id")), direction);
}

pub(crate) fn decode(row: QueryResult) -> Result<Entry> {
    Ok(Entry {
        id: row.try_get("", "id")?,
        doc_id: row.try_get("", "doc_id")?,
        native_id: row.try_get("", "native_id")?,
        parent_id: row.try_get("", "parent_id")?,
        child_id: row.try_get("", "child_id")?,
        name: row.try_get("", "name")?,
        position: row.try_get("", "position")?,
    })
}

pub(crate) async fn neighbor(
    db: &impl ConnectionTrait,
    parent: &str,
    exclude: Option<&str>,
    bound: Option<(&[u8], &str)>,
    ascending: bool,
) -> Result<Option<Entry>> {
    let mut query = visible(Some(parent), exclude);
    if let Some((position, id)) = bound {
        query.and_where(tuple_after(position, id, ascending));
    }
    ordered(&mut query, ascending);
    query.limit(1);
    db.query_one(&query).await?.map(decode).transpose()
}

/// Batch the indexed per-parent tail lookups; never fetch a directory's full adjacency.
pub(crate) async fn tails(
    db: &impl ConnectionTrait,
    parents: &[String],
) -> Result<BTreeMap<String, Vec<u8>>> {
    let mut result = BTreeMap::new();
    for batch in parents.chunks(PAGE_SIZE) {
        let mut tail = visible(None, None);
        tail.clear_selects()
            .column((Alias::new("e"), Alias::new("position")))
            .and_where(col("e", "parent_id").eq(col("selected_parent", "id")));
        ordered(&mut tail, false);
        tail.limit(1);
        let mut query = Query::select();
        query
            .expr_as(col("selected_parent", "id"), Alias::new("parent_id"))
            .expr_as(tail, Alias::new("position"))
            .from_as(Alias::new("p03_item"), Alias::new("selected_parent"))
            .and_where(col("selected_parent", "id").is_in(batch.to_vec()));
        for row in db.query_all(&query).await? {
            if let Some(position) = row.try_get::<Option<Vec<u8>>>("", "position")? {
                result.insert(row.try_get("", "parent_id")?, position);
            }
        }
    }
    Ok(result)
}

impl Store {
    /// SQL-only lookup, including tombstones. Does not decode a Loro document.
    pub async fn item(&self, id: &str) -> Result<Option<item::Model>> {
        public_id(id)?;
        Ok(item::Entity::find_by_id(id).one(&self.db).await?)
    }

    pub async fn entry_record(&self, id: &str) -> Result<Option<entry::Model>> {
        public_id(id)?;
        Ok(entry::Entity::find_by_id(id).one(&self.db).await?)
    }

    /// Resolve a bounded group of fixture keys from the durable identity mapping.
    pub async fn resolve_items(&self, keys: &[String]) -> Result<BTreeMap<String, String>> {
        if keys.len() > 2 * SHARD_RECORDS {
            return Err(Error::Budget("identity lookup"));
        }
        let mut result = BTreeMap::new();
        for batch in keys.chunks(128) {
            for row in item::Entity::find()
                .filter(item::Column::InputKey.is_in(batch.to_vec()))
                .all(&self.db)
                .await?
            {
                result.insert(row.input_key, row.id);
            }
        }
        Ok(result)
    }

    /// Live keyset pagination; restart after a mutation notification for a coherent walk.
    pub async fn children(
        &self,
        parent: &str,
        after: Option<&Cursor>,
        limit: usize,
    ) -> Result<Page> {
        public_id(parent)?;
        if !(1..=PAGE_SIZE).contains(&limit) {
            return Err(Error::Budget("page records"));
        }
        let mut query = visible(Some(parent), None);
        if let Some(cursor) = after {
            if cursor.parent_id != parent {
                return Err(Error::Invalid("cursor parent".into()));
            }
            public_id(&cursor.entry_id)?;
            position(&cursor.position)?;
            query.and_where(tuple_after(&cursor.position, &cursor.entry_id, true));
        }
        ordered(&mut query, true);
        query.limit((limit + 1) as u64);
        let mut entries = self
            .db
            .query_all(&query)
            .await?
            .into_iter()
            .map(decode)
            .collect::<Result<Vec<_>>>()?;
        let more = entries.len() > limit;
        entries.truncate(limit);
        let next = if more {
            entries.last().map(|entry| Cursor {
                parent_id: parent.to_owned(),
                position: entry.position.clone(),
                entry_id: entry.id.clone(),
            })
        } else {
            None
        };
        Ok(Page { entries, next })
    }

    pub async fn parents(
        &self,
        child: &str,
        after_id: Option<&str>,
        limit: usize,
    ) -> Result<Vec<Entry>> {
        public_id(child)?;
        if !(1..=PAGE_SIZE).contains(&limit) {
            return Err(Error::Budget("page records"));
        }
        let mut query = visible(None, None);
        query.and_where(col("e", "child_id").eq(child));
        if let Some(after) = after_id {
            public_id(after)?;
            query.and_where(col("e", "id").gt(after));
        }
        query
            .order_by((Alias::new("e"), Alias::new("id")), Order::Asc)
            .limit(limit as u64);
        self.db
            .query_all(&query)
            .await?
            .into_iter()
            .map(decode)
            .collect()
    }
}
