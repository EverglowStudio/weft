//! Declarative product layouts on the existing platform connection.
use crate::{StoreError, repository::db};
use sea_orm::{
    ConnectionTrait, DatabaseTransaction, DbBackend, EntityTrait, Schema,
    sea_query::{
        Alias, Expr, ExprTrait, Func, Index, IndexCreateStatement, Order, PostgresQueryBuilder,
        Query, SqliteQueryBuilder, TableBuilder, TableCreateStatement, Value,
    },
};
use std::collections::BTreeMap;

struct Table {
    name: String,
    create: TableCreateStatement,
}

struct ProductIndex {
    name: &'static str,
    table: &'static str,
    columns: &'static [&'static str],
    unique: bool,
}

impl ProductIndex {
    fn create(&self) -> IndexCreateStatement {
        let mut index = Index::create();
        index.name(self.name).table(Alias::new(self.table));
        for column in self.columns {
            index.col(Alias::new(*column));
        }
        if self.unique {
            index.unique();
        }
        index
    }
}

/// A versioned product owns its declared tables and indexes. The prefix also
/// identifies orphan objects when an old or partial product has no version row.
pub struct ProductSchema {
    prefix: &'static str,
    version: i32,
    version_column: &'static str,
    builder: Schema,
    tables: Vec<Table>,
    indexes: Vec<ProductIndex>,
}

impl ProductSchema {
    pub fn new<E: EntityTrait>(
        backend: DbBackend,
        prefix: &'static str,
        version: i32,
        metadata: E,
        version_column: &'static str,
    ) -> Self {
        Self {
            prefix,
            version,
            version_column,
            builder: Schema::new(backend),
            tables: Vec::new(),
            indexes: Vec::new(),
        }
        .table(metadata)
    }

    pub fn table<E: EntityTrait>(mut self, entity: E) -> Self {
        self.tables.push(Table {
            name: entity.table_name().into(),
            create: self.builder.create_table_from_entity(entity),
        });
        self
    }

    pub fn index(
        mut self,
        name: &'static str,
        table: &'static str,
        columns: &'static [&'static str],
        unique: bool,
    ) -> Self {
        self.indexes.push(ProductIndex {
            name,
            table,
            columns,
            unique,
        });
        self
    }

    /// Create only in an empty product namespace. The caller's transaction
    /// makes the catalog and the entire metadata seed visible atomically.
    pub async fn initialize(
        &self,
        tx: &DatabaseTransaction,
        seed: &[(&str, Value)],
    ) -> Result<(), StoreError> {
        if tx.get_database_backend() == DbBackend::Postgres {
            let lock = Query::select()
                .expr(
                    Func::cust(Alias::new("pg_advisory_xact_lock"))
                        .arg(Func::cust(Alias::new("hashtext")).arg(self.prefix)),
                )
                .to_owned();
            db!(tx.query_one(&lock))?;
        }
        if !self.layout_matches(tx).await? {
            for table in &self.tables {
                db!(tx.execute(&table.create))?;
            }
            for index in &self.indexes {
                db!(tx.execute(&index.create()))?;
            }
            let mut insert = Query::insert();
            insert
                .into_table(Alias::new(&self.tables[0].name))
                .columns(
                    ["id", self.version_column]
                        .into_iter()
                        .chain(seed.iter().map(|(key, _)| *key))
                        .map(Alias::new),
                )
                .values_panic(
                    [Expr::value(1), Expr::value(self.version)]
                        .into_iter()
                        .chain(seed.iter().map(|(_, value)| Expr::value(value.clone()))),
                );
            db!(tx.execute(&insert))?;
            return Ok(());
        }
        self.validate_version(tx).await
    }

    /// Validate without repairing any part of an existing layout.
    pub async fn validate(&self, conn: &impl ConnectionTrait) -> Result<(), StoreError> {
        if !self.layout_matches(conn).await? {
            return Err(StoreError::Schema);
        }
        self.validate_version(conn).await
    }

    async fn validate_version(&self, conn: &impl ConnectionTrait) -> Result<(), StoreError> {
        let query = Query::select()
            .columns([Alias::new("id"), Alias::new(self.version_column)])
            .from(Alias::new(&self.tables[0].name))
            .limit(2)
            .to_owned();
        let rows = db!(conn.query_all(&query))?;
        match rows.as_slice() {
            [row]
                if row.try_get::<i32>("", "id")? == 1
                    && row.try_get::<i32>("", self.version_column)? == self.version =>
            {
                Ok(())
            }
            _ => Err(StoreError::Schema),
        }
    }

    async fn layout_matches(&self, conn: &impl ConnectionTrait) -> Result<bool, StoreError> {
        match conn.get_database_backend() {
            DbBackend::Sqlite => self.sqlite_layout(conn).await,
            DbBackend::Postgres => self.postgres_layout(conn).await,
            _ => Err(StoreError::InvalidDatabase),
        }
    }

    fn objects(&self, name: Expr) -> Expr {
        Func::cust(Alias::new("substr"))
            .arg(name.clone())
            .arg(1)
            .arg(self.prefix.len() as i32)
            .eq(self.prefix)
            .or(name.is_in(
                self.tables
                    .iter()
                    .map(|t| t.name.as_str())
                    .chain(self.indexes.iter().map(|i| i.name)),
            ))
    }

    async fn sqlite_layout(&self, conn: &impl ConnectionTrait) -> Result<bool, StoreError> {
        let expected: BTreeMap<_, _> = self
            .tables
            .iter()
            .map(|t| (t.name.clone(), t.create.to_string(SqliteQueryBuilder)))
            .chain(
                self.indexes
                    .iter()
                    .map(|i| (i.name.into(), i.create().to_string(SqliteQueryBuilder))),
            )
            .collect();
        let query = Query::select()
            .columns([Alias::new("name"), Alias::new("sql")])
            .from(Alias::new("sqlite_schema"))
            .and_where(
                self.objects(Expr::col(Alias::new("name")))
                    .or(Expr::col(Alias::new("tbl_name"))
                        .is_in(self.tables.iter().map(|table| table.name.as_str()))),
            )
            .and_where(Expr::col(Alias::new("sql")).is_not_null())
            .limit(expected.len() as u64 + 1)
            .to_owned();
        let rows = db!(conn.query_all(&query))?;
        if rows.is_empty() {
            return Ok(false);
        }
        let actual: BTreeMap<String, String> = rows
            .iter()
            .map(|r| Ok((r.try_get("", "name")?, r.try_get("", "sql")?)))
            .collect::<Result<_, sea_orm::DbErr>>()?;
        if actual != expected {
            return Err(StoreError::Schema);
        }
        Ok(true)
    }

    async fn postgres_layout(&self, conn: &impl ConnectionTrait) -> Result<bool, StoreError> {
        let name = Alias::new("table_name");
        let query = Query::select()
            .column(name.clone())
            .from((Alias::new("information_schema"), Alias::new("tables")))
            .and_where(
                Expr::col(Alias::new("table_schema")).eq(Func::cust(Alias::new("current_schema"))),
            )
            .and_where(self.objects(Expr::col(name)))
            .limit(self.tables.len() as u64 + 1)
            .to_owned();
        let tables = db!(conn.query_all(&query))?;
        let orphan_indexes = Query::select()
            .column(Alias::new("indexname"))
            .from(Alias::new("pg_indexes"))
            .and_where(
                Expr::col(Alias::new("schemaname")).eq(Func::cust(Alias::new("current_schema"))),
            )
            .and_where(self.objects(Expr::col(Alias::new("indexname"))))
            .and_where(
                Expr::col(Alias::new("tablename"))
                    .is_not_in(self.tables.iter().map(|table| table.name.as_str())),
            )
            .limit(1)
            .to_owned();
        if db!(conn.query_one(&orphan_indexes))?.is_some() {
            return Err(StoreError::Schema);
        }
        if tables.is_empty() {
            return Ok(false);
        }
        if tables.len() != self.tables.len() {
            return Err(StoreError::Schema);
        }
        for table in &self.tables {
            let cols = Query::select()
                .columns(
                    [
                        "column_name",
                        "is_nullable",
                        "data_type",
                        "character_maximum_length",
                        "column_default",
                    ]
                    .map(Alias::new),
                )
                .from((Alias::new("information_schema"), Alias::new("columns")))
                .and_where(
                    Expr::col(Alias::new("table_schema"))
                        .eq(Func::cust(Alias::new("current_schema"))),
                )
                .and_where(Expr::col(Alias::new("table_name")).eq(table.name.clone()))
                .order_by(Alias::new("ordinal_position"), Order::Asc)
                .to_owned();
            let rows = db!(conn.query_all(&cols))?;
            let columns = table.create.get_columns();
            if rows.len() != columns.len() {
                return Err(StoreError::Schema);
            }
            for (row, column) in rows.iter().zip(columns) {
                let mut ty = row
                    .try_get::<String>("", "data_type")?
                    .replace("character varying", "varchar")
                    .replace("boolean", "bool");
                if let Some(length) = row.try_get::<Option<i32>>("", "character_maximum_length")? {
                    ty.push_str(&format!("({length})"));
                }
                let mut expected = String::new();
                PostgresQueryBuilder.prepare_column_type(
                    column.get_column_type().ok_or(StoreError::Schema)?,
                    &mut expected,
                );
                let spec = column.get_column_spec();
                if ty != expected
                    || row.try_get::<String>("", "column_name")? != column.get_column_name()
                    || (row.try_get::<String>("", "is_nullable")? == "YES")
                        != (spec.nullable != Some(false) && !spec.primary_key)
                    || row
                        .try_get::<Option<String>>("", "column_default")?
                        .is_some()
                        != (spec.default.is_some() || spec.auto_increment)
                {
                    return Err(StoreError::Schema);
                }
            }
            self.postgres_indexes(conn, table).await?;
        }
        Ok(true)
    }

    async fn postgres_indexes(
        &self,
        conn: &impl ConnectionTrait,
        table: &Table,
    ) -> Result<(), StoreError> {
        // These schemas declare their keys and indexes explicitly. Other
        // constraints and user triggers can change which writes are accepted.
        let changed_behavior = Query::select()
            .column(Alias::new("oid"))
            .from_as((Alias::new("pg_catalog"), Alias::new("pg_class")), Alias::new("t"))
            .and_where(Expr::cust("t.relnamespace = current_schema()::regnamespace"))
            .and_where(Expr::col((Alias::new("t"), Alias::new("relname"))).eq(table.name.clone()))
            .and_where(Expr::cust(
                "(EXISTS (SELECT 1 FROM pg_catalog.pg_constraint c WHERE c.conrelid = t.oid AND c.contype IN ('c','f','x')) OR EXISTS (SELECT 1 FROM pg_catalog.pg_trigger g WHERE g.tgrelid = t.oid AND NOT g.tgisinternal))"
            ))
            .to_owned();
        if db!(conn.query_one(&changed_behavior))?.is_some() {
            return Err(StoreError::Schema);
        }
        // PostgreSQL normalizes index DDL. Read the physical key list and
        // uniqueness, including the primary key, in the current schema only.
        let query = postgres_index_catalog(&table.name);
        let rows = db!(conn.query_all(&query))?;
        let primary: Vec<String> = table
            .create
            .get_indexes()
            .iter()
            .filter(|i| i.is_primary_key())
            .flat_map(|i| i.get_index_spec().get_column_names())
            .chain(
                table
                    .create
                    .get_columns()
                    .iter()
                    .filter(|c| c.get_column_spec().primary_key)
                    .map(|c| c.get_column_name()),
            )
            .collect();
        let mut expected: BTreeMap<_, _> = self
            .indexes
            .iter()
            .filter(|i| i.table == table.name)
            .map(|i| (i.name.to_owned(), (i.unique, i.columns.join(","))))
            .collect();
        if !primary.is_empty() {
            expected.insert(String::new(), (true, primary.join(",")));
        }
        for row in rows {
            if !row.try_get::<bool>("", "ordinary")?
                || !row.try_get::<String>("", "included")?.is_empty()
            {
                return Err(StoreError::Schema);
            }
            let key = if row.try_get::<bool>("", "primary_key")? {
                String::new()
            } else {
                row.try_get("", "name")?
            };
            let value = (
                row.try_get("", "unique_key")?,
                row.try_get::<String>("", "columns")?.replace('"', ""),
            );
            if expected.remove(&key) != Some(value) {
                return Err(StoreError::Schema);
            }
        }
        if !expected.is_empty() {
            return Err(StoreError::Schema);
        }
        Ok(())
    }
}

/// Inspect physical PostgreSQL keys, including predicates, direction and access method.
pub(crate) fn postgres_index_catalog(table: &str) -> sea_orm::sea_query::SelectStatement {
    let ordinary = "x.indisvalid AND x.indisready AND x.indpred IS NULL AND x.indexprs IS NULL
        AND am.amname = 'btree' AND NOT x.indnullsnotdistinct
        AND NOT EXISTS (SELECT 1 FROM unnest(x.indoption) AS opt WHERE opt <> 0)";
    let keys = "array_to_string(ARRAY(SELECT pg_get_indexdef(x.indexrelid, n, false)
        FROM generate_series(1, x.indnkeyatts) n ORDER BY n), ',')";
    let included = "array_to_string(ARRAY(SELECT pg_get_indexdef(x.indexrelid, n, false)
        FROM generate_series(x.indnkeyatts + 1, x.indnatts) n ORDER BY n), ',')";
    Query::select()
        .expr_as(Expr::cust("i.relname::text"), Alias::new("name"))
        .expr_as(Expr::cust("x.indisprimary"), Alias::new("primary_key"))
        .expr_as(Expr::cust("x.indisunique"), Alias::new("unique_key"))
        .expr_as(Expr::cust(ordinary), Alias::new("ordinary"))
        .expr_as(Expr::cust(keys), Alias::new("columns"))
        .expr_as(Expr::cust(included), Alias::new("included"))
        .from_as(Alias::new("pg_index"), Alias::new("x"))
        .from_as(Alias::new("pg_class"), Alias::new("i"))
        .from_as(Alias::new("pg_class"), Alias::new("t"))
        .from_as(Alias::new("pg_am"), Alias::new("am"))
        .and_where(Expr::cust(
            "i.oid = x.indexrelid AND t.oid = x.indrelid AND am.oid = i.relam
                             AND t.relnamespace = current_schema()::regnamespace",
        ))
        .and_where(Expr::col((Alias::new("t"), Alias::new("relname"))).eq(table))
        .to_owned()
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use sea_orm::{
        Database, TransactionTrait,
        sea_query::{ColumnDef, Table as SqlTable},
    };
    mod metadata {
        use sea_orm::entity::prelude::*;
        #[derive(Clone, Debug, Eq, PartialEq, DeriveEntityModel)]
        #[sea_orm(table_name = "contract_schema_meta")]
        pub struct Model {
            #[sea_orm(primary_key, auto_increment = false)]
            pub id: i32,
            pub version: i32,
            pub head: i64,
        }
        #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
        pub enum Relation {}
        impl ActiveModelBehavior for ActiveModel {}
    }

    async fn contract(url: &str) {
        let conn = Database::connect(url).await.unwrap();
        let layout = ProductSchema::new(
            conn.get_database_backend(),
            "contract_schema_",
            4,
            metadata::Entity,
            "version",
        )
        .index(
            "contract_schema_head",
            "contract_schema_meta",
            &["head"],
            true,
        );
        let seed = [("head", 0i64.into())];
        for _ in 0..2 {
            let tx = crate::ledger::begin(&conn).await.unwrap();
            layout.initialize(&tx, &seed).await.unwrap();
            tx.commit().await.unwrap();
            layout.validate(&conn).await.unwrap();
        }
        let tx = conn.begin().await.unwrap();
        let change = Query::update()
            .table(Alias::new("contract_schema_meta"))
            .value(Alias::new("version"), 3)
            .to_owned();
        tx.execute(&change).await.unwrap();
        assert!(matches!(
            layout.validate(&tx).await,
            Err(StoreError::Schema)
        ));
        assert!(matches!(
            layout.initialize(&tx, &seed).await,
            Err(StoreError::Schema)
        ));
        tx.rollback().await.unwrap();

        let tx = conn.begin().await.unwrap();
        let extra = SqlTable::alter()
            .table(Alias::new("contract_schema_meta"))
            .add_column(ColumnDef::new(Alias::new("unexpected")).integer())
            .to_owned();
        tx.execute(&extra).await.unwrap();
        assert!(matches!(
            layout.initialize(&tx, &seed).await,
            Err(StoreError::Schema)
        ));
        tx.rollback().await.unwrap();

        let tx = conn.begin().await.unwrap();
        let drop = Index::drop().name("contract_schema_head").to_owned();
        tx.execute(&drop).await.unwrap();
        let wrong = Index::create()
            .name("contract_schema_head")
            .table(Alias::new("contract_schema_meta"))
            .col(Alias::new("id"))
            .to_owned();
        tx.execute(&wrong).await.unwrap();
        assert!(matches!(
            layout.validate(&tx).await,
            Err(StoreError::Schema)
        ));
        tx.rollback().await.unwrap();
        layout.validate(&conn).await.unwrap();
        if conn.get_database_backend() == DbBackend::Postgres {
            for ddl in [
                "ALTER TABLE contract_schema_meta ADD CONSTRAINT cap CHECK (head < 3)",
                "CREATE TRIGGER extra BEFORE UPDATE ON contract_schema_meta FOR EACH ROW EXECUTE FUNCTION pg_catalog.suppress_redundant_updates_trigger()",
            ] {
                let tx = conn.begin().await.unwrap();
                tx.execute_unprepared(ddl).await.unwrap();
                assert!(matches!(
                    layout.validate(&tx).await,
                    Err(StoreError::Schema)
                ));
                assert!(matches!(
                    layout.initialize(&tx, &seed).await,
                    Err(StoreError::Schema)
                ));
                tx.rollback().await.unwrap();
                layout.validate(&conn).await.unwrap();
            }
        }
        conn.close().await.unwrap();
    }

    #[tokio::test]
    async fn sqlite_product_schema_rejects_existing_version_columns_and_indexes() {
        contract("sqlite::memory:").await;
    }

    #[cfg(feature = "postgres")]
    #[tokio::test]
    #[ignore = "requires a dedicated WEFT_TEST_DATABASE_URL"]
    async fn postgres_product_schema_rejects_existing_version_columns_and_indexes() {
        contract(&std::env::var("WEFT_TEST_DATABASE_URL").unwrap()).await;
    }
}
