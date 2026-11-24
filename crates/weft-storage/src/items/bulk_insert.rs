//! Cached SeaQuery-built INSERT templates for bounded bulk projection writes.
use super::{
    ItemError, ItemResult,
    apply_timing::{Phase, Timer},
};
use crate::repository::db;
use sea_orm::{
    ConnectionTrait, DatabaseTransaction, DbBackend, QueryResult, Statement, Value,
    sea_query::{
        Alias, Expr, InsertStatement, OnConflict, PostgresQueryBuilder, Query, SqliteQueryBuilder,
    },
};
use std::{collections::HashMap, sync::OnceLock};

pub(super) const INDEX_LADDER: [usize; 6] = [1024, 256, 64, 16, 4, 1];
pub(super) const OWNER_LADDER: [usize; 5] = [500, 128, 32, 8, 1];

pub(super) struct InsertLadder<const K: usize> {
    sizes: [usize; K],
    sqlite: [OnceLock<String>; K],
    postgres: [OnceLock<String>; K],
    build: fn(usize) -> InsertStatement,
}

impl<const K: usize> InsertLadder<K> {
    pub(super) const fn new(sizes: [usize; K], build: fn(usize) -> InsertStatement) -> Self {
        Self {
            sizes,
            sqlite: [const { OnceLock::new() }; K],
            postgres: [const { OnceLock::new() }; K],
            build,
        }
    }

    fn template(&self, backend: DbBackend, slot: usize) -> Option<&str> {
        let cache = match backend {
            DbBackend::Sqlite => &self.sqlite[slot],
            DbBackend::Postgres => &self.postgres[slot],
            _ => return None,
        };
        Some(cache.get_or_init(|| {
            let statement = (self.build)(self.sizes[slot]);
            match backend {
                DbBackend::Sqlite => statement.build(SqliteQueryBuilder).0,
                DbBackend::Postgres => statement.build(PostgresQueryBuilder).0,
                _ => unreachable!("non-sqlite/postgres backends return early"),
            }
        }))
    }

    fn next_slot(&self, remaining: usize) -> usize {
        self.sizes
            .iter()
            .position(|&size| size <= remaining)
            .unwrap_or(K - 1)
    }

    pub(super) async fn execute<T>(
        &self,
        tx: &DatabaseTransaction,
        rows: &[T],
        columns: usize,
        phase: Phase,
        mut push_row: impl FnMut(&T, &mut Vec<Value>),
    ) -> ItemResult<()> {
        if rows.is_empty() {
            return Ok(());
        }
        let backend = tx.get_database_backend();
        let mut offset = 0usize;
        while offset < rows.len() {
            let slot = self.next_slot(rows.len() - offset);
            let chunk_len = self.sizes[slot];
            let mut values = Vec::with_capacity(chunk_len * columns);
            for row in &rows[offset..offset + chunk_len] {
                push_row(row, &mut values);
            }
            let statement = self.statement(backend, slot, values);
            let _timer = Timer::start(phase);
            db!(tx.execute_raw(statement))?;
            offset += chunk_len;
        }
        Ok(())
    }

    pub(super) async fn execute_owned<T>(
        &self,
        tx: &DatabaseTransaction,
        rows: Vec<T>,
        columns: usize,
        phase: Phase,
        mut push_row: impl FnMut(T, &mut Vec<Value>),
    ) -> ItemResult<()> {
        if rows.is_empty() {
            return Ok(());
        }
        let backend = tx.get_database_backend();
        let mut iter = rows.into_iter();
        while iter.len() > 0 {
            let slot = self.next_slot(iter.len());
            let chunk_len = self.sizes[slot];
            let mut values = Vec::with_capacity(chunk_len * columns);
            for row in iter.by_ref().take(chunk_len) {
                push_row(row, &mut values);
            }
            let statement = self.statement(backend, slot, values);
            let _timer = Timer::start(phase);
            db!(tx.execute_raw(statement))?;
        }
        Ok(())
    }

    pub(super) async fn query_all<T>(
        &self,
        tx: &DatabaseTransaction,
        rows: &[T],
        columns: usize,
        phase: Phase,
        mut push_row: impl FnMut(&T, &mut Vec<Value>),
    ) -> ItemResult<Vec<QueryResult>> {
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        let backend = tx.get_database_backend();
        let mut out = Vec::with_capacity(rows.len());
        let mut offset = 0usize;
        while offset < rows.len() {
            let slot = self.next_slot(rows.len() - offset);
            let chunk_len = self.sizes[slot];
            let mut values = Vec::with_capacity(chunk_len * columns);
            for row in &rows[offset..offset + chunk_len] {
                push_row(row, &mut values);
            }
            let statement = self.statement(backend, slot, values);
            let _timer = Timer::start(phase);
            let chunk_rows = db!(tx.query_all_raw(statement))?;
            out.extend(chunk_rows);
            offset += chunk_len;
        }
        Ok(out)
    }

    fn statement(&self, backend: DbBackend, slot: usize, values: Vec<Value>) -> Statement {
        if let Some(sql) = self.template(backend, slot) {
            Statement::from_sql_and_values(backend, sql, values)
        } else {
            let sql = (self.build)(self.sizes[slot]).build(SqliteQueryBuilder).0;
            Statement::from_sql_and_values(backend, sql, values)
        }
    }
}

pub(super) fn build_insert<const N: usize>(
    table: &str,
    columns: [&str; N],
    rows: usize,
) -> InsertStatement {
    let mut insert = Query::insert();
    insert
        .into_table(Alias::new(table))
        .columns(columns.map(Alias::new));
    for _ in 0..rows {
        insert
            .values(std::array::from_fn::<_, N, _>(|_| Expr::val(0i32)))
            .expect("fixed column count matches insert schema");
    }
    insert
}

pub(super) fn build_insert_returning_keys<const N: usize>(
    table: &str,
    public_id: &str,
    columns: [&str; N],
    rows: usize,
) -> InsertStatement {
    let mut insert = build_insert(table, columns, rows);
    insert.returning(Query::returning().columns([public_id, "local_id"].map(Alias::new)));
    insert
}

/// RETURNING does not define a row order. Associate the database-assigned
/// keys with their actual UUIDs before indexing owners or resolving endpoints.
pub(super) fn returned_local_ids(
    rows: Vec<QueryResult>,
    public_id: &str,
    input: impl ExactSizeIterator<Item = [u8; 16]>,
) -> ItemResult<Vec<i64>> {
    if rows.len() != input.len() {
        return Err(ItemError::Schema);
    }
    let mut keys = HashMap::with_capacity(rows.len());
    for row in rows {
        let id: [u8; 16] = row
            .try_get::<Vec<u8>>("", public_id)?
            .try_into()
            .map_err(|_| ItemError::Schema)?;
        let key: i64 = row.try_get("", "local_id")?;
        if key <= 0 || keys.insert(id, key).is_some() {
            return Err(ItemError::Schema);
        }
    }
    input
        .map(|id| keys.remove(&id).ok_or(ItemError::Schema))
        .collect()
}

pub(super) fn build_upsert<const N: usize, const C: usize, const U: usize>(
    table: &str,
    columns: [&str; N],
    conflict: [&str; C],
    update: [&str; U],
    rows: usize,
) -> InsertStatement {
    let mut insert = build_insert(table, columns, rows);
    insert.on_conflict(
        OnConflict::columns(conflict.map(Alias::new))
            .update_columns(update.map(Alias::new))
            .to_owned(),
    );
    insert
}

#[cfg(test)]
mod tests {
    use super::*;

    static TEST_INSERT: InsertLadder<6> = InsertLadder::new(INDEX_LADDER, |rows| {
        build_insert("t", ["a", "b", "c"], rows)
    });
    static TEST_UPSERT: InsertLadder<6> = InsertLadder::new(INDEX_LADDER, |rows| {
        build_upsert("t", ["a", "b", "c"], ["a"], ["b", "c"], rows)
    });
    static TEST_RETURNING: InsertLadder<5> = InsertLadder::new(OWNER_LADDER, |rows| {
        build_insert_returning_keys("t", "a", ["a", "b"], rows)
    });

    #[test]
    fn cached_templates_match_direct_sea_query_on_sqlite_and_postgres() {
        let mut direct = Query::insert();
        direct
            .into_table(Alias::new("t"))
            .columns(["a", "b", "c"].map(Alias::new));
        for idx in 0..4 {
            direct
                .values([
                    Value::from(idx as i64).into(),
                    Value::from("text").into(),
                    Value::from(vec![1u8, 2u8]).into(),
                ])
                .unwrap();
        }
        assert_eq!(
            TEST_INSERT.template(DbBackend::Sqlite, 4).unwrap(),
            direct.build(SqliteQueryBuilder).0
        );
        assert_eq!(
            TEST_INSERT.template(DbBackend::Postgres, 4).unwrap(),
            direct.build(PostgresQueryBuilder).0
        );

        let mut upsert = direct.clone();
        upsert.on_conflict(
            OnConflict::columns([Alias::new("a")])
                .update_columns([Alias::new("b"), Alias::new("c")])
                .to_owned(),
        );
        assert_eq!(
            TEST_UPSERT.template(DbBackend::Sqlite, 4).unwrap(),
            upsert.build(SqliteQueryBuilder).0
        );
        assert_eq!(
            TEST_UPSERT.template(DbBackend::Postgres, 4).unwrap(),
            upsert.build(PostgresQueryBuilder).0
        );

        let mut returning = Query::insert();
        returning
            .into_table(Alias::new("t"))
            .columns(["a", "b"].map(Alias::new))
            .values([Value::from(1i64).into(), Value::from(true).into()])
            .unwrap()
            .returning(Query::returning().columns(["a", "local_id"].map(Alias::new)));
        assert_eq!(
            TEST_RETURNING.template(DbBackend::Postgres, 4).unwrap(),
            returning.build(PostgresQueryBuilder).0
        );
    }

    #[test]
    fn ladder_decomposes_arbitrary_row_counts_exactly() {
        for total in [
            0, 1, 3, 4, 5, 15, 16, 17, 63, 64, 255, 500, 1023, 1024, 1025, 2500,
        ] {
            let mut remaining = total;
            let mut sum = 0usize;
            while remaining > 0 {
                let size = INDEX_LADDER[TEST_INSERT.next_slot(remaining)];
                assert!(size <= remaining);
                sum += size;
                remaining -= size;
            }
            assert_eq!(sum, total);
        }
    }
}
