use crate::{
    Error, SchemaState, create_schema,
    entities::{operation, root, session},
    schema_state, validate_schema,
};
use sea_orm::{
    AccessMode, ConnectOptions, ConnectionTrait, Database, DatabaseConnection, DatabaseTransaction,
    DbBackend, IsolationLevel, Schema, TransactionOptions, TransactionTrait,
    sea_query::{Alias, ColumnDef, Expr, ExprTrait, Func, Index, JoinType, Order, Query, Table},
};

const NAMES: [&str; 3] = [
    "weft_writeback_root",
    "weft_writeback_session",
    "weft_writeback_operation",
];

async fn current_schema(connection: &impl ConnectionTrait) -> Option<String> {
    connection
        .query_one(Query::select().expr_as(
            Func::cust(Alias::new("pg_catalog.current_schema")).cast_as(Alias::new("text")),
            Alias::new("name"),
        ))
        .await
        .unwrap()
        .unwrap()
        .try_get("", "name")
        .unwrap()
}

async fn catalog(connection: &impl ConnectionTrait) -> Vec<(String, String)> {
    connection
        .query_all(
            Query::select()
                .expr_as(
                    Expr::col((Alias::new("c"), Alias::new("relname"))).cast_as(Alias::new("text")),
                    Alias::new("name"),
                )
                .expr_as(
                    Expr::col((Alias::new("c"), Alias::new("relkind"))).cast_as(Alias::new("text")),
                    Alias::new("kind"),
                )
                .from_as(
                    (Alias::new("pg_catalog"), Alias::new("pg_class")),
                    Alias::new("c"),
                )
                .join_as(
                    JoinType::InnerJoin,
                    (Alias::new("pg_catalog"), Alias::new("pg_namespace")),
                    Alias::new("n"),
                    Expr::col((Alias::new("c"), Alias::new("relnamespace")))
                        .equals((Alias::new("n"), Alias::new("oid"))),
                )
                .and_where(
                    Expr::col((Alias::new("n"), Alias::new("nspname")))
                        .eq(Func::cust(Alias::new("pg_catalog.current_schema"))),
                )
                .order_by((Alias::new("c"), Alias::new("relname")), Order::Asc),
        )
        .await
        .unwrap()
        .into_iter()
        .map(|row| {
            (
                row.try_get("", "name").unwrap(),
                row.try_get("", "kind").unwrap(),
            )
        })
        .collect()
}

// A central caller explicitly provisions a fresh isolated database for each
// exact contract. Only this test owns the single connection; production borrows
// it. No URL fallback, Store migration, CAS, or second pool is created here.
async fn fresh_database() -> DatabaseConnection {
    let url = std::env::var("WEFT_TEST_DATABASE_URL")
        .expect("fresh empty isolated PostgreSQL WEFT_TEST_DATABASE_URL required");
    assert!(url.starts_with("postgres://") || url.starts_with("postgresql://"));
    let mut options = ConnectOptions::new(url);
    options
        .max_connections(1)
        .min_connections(1)
        .sqlx_logging(false)
        .set_schema_search_path("public");
    let db = Database::connect(options)
        .await
        .expect("requires existing weft-storage/postgres driver feature and fresh PG fixture");
    assert_eq!(db.get_database_backend(), DbBackend::Postgres);
    assert_eq!(current_schema(&db).await.as_deref(), Some("public"));
    assert!(
        catalog(&db).await.is_empty(),
        "each exact requires an empty public schema"
    );
    db
}

async fn transaction(db: &DatabaseConnection, access: AccessMode) -> DatabaseTransaction {
    db.begin_with_options(TransactionOptions {
        isolation_level: Some(IsolationLevel::ReadCommitted),
        access_mode: Some(access),
        ..Default::default()
    })
    .await
    .unwrap()
}

async fn create_named_table(connection: &impl ConnectionTrait, name: &str) {
    connection
        .execute(
            Table::create()
                .table(Alias::new(name))
                .col(ColumnDef::new(Alias::new("id")).integer()),
        )
        .await
        .unwrap();
}

async fn local_search_path(tx: &DatabaseTransaction, path: &str) {
    // A test-only transaction-local setting, expressed through the same builder.
    // Qualified built-ins still resolve with an empty search_path.
    tx.query_one(
        Query::select().expr(Func::cust(Alias::new("pg_catalog.set_config")).args([
            Expr::val("search_path"),
            Expr::val(path),
            Expr::val(true),
        ])),
    )
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "central only: fresh isolated WEFT_TEST_DATABASE_URL and weft-storage/postgres"]
async fn absence_is_read_only_borrowed_and_does_not_enable_pg_journal() {
    let db = fresh_database().await;
    assert_eq!(schema_state(&db).await.unwrap(), SchemaState::Absent);
    let tx = transaction(&db, AccessMode::ReadOnly).await;
    let before = catalog(&tx).await;
    assert_eq!(schema_state(&tx).await.unwrap(), SchemaState::Absent);
    for result in [create_schema(&tx).await, validate_schema(&tx).await] {
        assert!(matches!(
            result,
            Err(Error::Invalid("writeback requires node-local SQLite"))
        ));
    }
    assert_eq!(catalog(&tx).await, before);
    // The reader must not close/commit/replace the caller's read-only transaction.
    tx.rollback().await.unwrap();
    assert_eq!(schema_state(&db).await.unwrap(), SchemaState::Absent);
    db.close().await.unwrap();
}

#[tokio::test]
#[ignore = "central only: fresh isolated WEFT_TEST_DATABASE_URL and weft-storage/postgres"]
async fn every_partial_or_full_named_layout_is_rejected_inside_its_original_transaction() {
    let db = fresh_database().await;
    for mask in 1..8 {
        let tx = transaction(&db, AccessMode::ReadWrite).await;
        for (bit, name) in NAMES.into_iter().enumerate() {
            if mask & (1 << bit) != 0 {
                create_named_table(&tx, name).await;
            }
        }
        let before = catalog(&tx).await;
        assert!(
            matches!(schema_state(&tx).await, Err(Error::Schema)),
            "mask {mask}"
        );
        assert_eq!(catalog(&tx).await, before);
        tx.rollback().await.unwrap();
        assert!(catalog(&db).await.is_empty());
        assert_eq!(schema_state(&db).await.unwrap(), SchemaState::Absent);
    }
    db.close().await.unwrap();
}

#[tokio::test]
#[ignore = "central only: fresh isolated WEFT_TEST_DATABASE_URL and weft-storage/postgres"]
async fn even_all_format_two_columns_do_not_make_postgres_a_supported_journal() {
    let db = fresh_database().await;
    let tx = transaction(&db, AccessMode::ReadWrite).await;
    let schema = Schema::new(DbBackend::Postgres);
    // Deliberate unsupported fixture only; the production create hook stays rejected.
    for statement in [
        schema.create_table_from_entity(root::Entity),
        schema.create_table_from_entity(session::Entity),
        schema.create_table_from_entity(operation::Entity),
    ] {
        tx.execute(&statement).await.unwrap();
    }
    assert!(matches!(schema_state(&tx).await, Err(Error::Schema)));
    assert!(matches!(
        validate_schema(&tx).await,
        Err(Error::Invalid("writeback requires node-local SQLite"))
    ));
    tx.rollback().await.unwrap();
    assert_eq!(schema_state(&db).await.unwrap(), SchemaState::Absent);
    db.close().await.unwrap();
}

#[tokio::test]
#[ignore = "central only: fresh isolated WEFT_TEST_DATABASE_URL and weft-storage/postgres"]
async fn index_occupants_and_quoted_ascii_case_aliases_are_rejected() {
    let db = fresh_database().await;
    let tx = transaction(&db, AccessMode::ReadWrite).await;
    create_named_table(&tx, "weft_writeback_root_backup").await;
    assert_eq!(schema_state(&tx).await.unwrap(), SchemaState::Absent);
    for name in NAMES {
        tx.execute(
            Index::create()
                .name(name)
                .table(Alias::new("weft_writeback_root_backup"))
                .col(Alias::new("id")),
        )
        .await
        .unwrap();
    }
    let before = catalog(&tx).await;
    assert!(
        before
            .iter()
            .any(|(name, kind)| name == NAMES[0] && kind == "i")
    );
    assert!(matches!(schema_state(&tx).await, Err(Error::Schema)));
    assert_eq!(catalog(&tx).await, before);
    tx.rollback().await.unwrap();
    let tx = transaction(&db, AccessMode::ReadWrite).await;
    for name in NAMES {
        create_named_table(&tx, &name.to_ascii_uppercase()).await;
    }
    let before = catalog(&tx).await;
    assert!(before.iter().any(|(name, _)| name == "WEFT_WRITEBACK_ROOT"));
    assert!(matches!(schema_state(&tx).await, Err(Error::Schema)));
    assert_eq!(catalog(&tx).await, before);
    tx.rollback().await.unwrap();
    assert_eq!(schema_state(&db).await.unwrap(), SchemaState::Absent);
    db.close().await.unwrap();
}

#[tokio::test]
#[ignore = "central only: fresh isolated WEFT_TEST_DATABASE_URL and weft-storage/postgres"]
async fn current_schema_is_exact_and_a_missing_namespace_is_not_absent() {
    let db = fresh_database().await;
    let tx = transaction(&db, AccessMode::ReadWrite).await;
    create_named_table(&tx, NAMES[0]).await;
    assert!(matches!(schema_state(&tx).await, Err(Error::Schema)));
    // Only select another existing schema; do not create objects in pg_catalog.
    local_search_path(&tx, "pg_catalog, public").await;
    assert_eq!(current_schema(&tx).await.as_deref(), Some("pg_catalog"));
    assert_eq!(schema_state(&tx).await.unwrap(), SchemaState::Absent);
    // Absence above says nothing about the still-existing object in public.
    local_search_path(&tx, "public, pg_catalog").await;
    assert_eq!(current_schema(&tx).await.as_deref(), Some("public"));
    assert!(matches!(schema_state(&tx).await, Err(Error::Schema)));
    for path in ["", "p15_absence_contract_nonexistent_schema"] {
        local_search_path(&tx, path).await;
        assert!(current_schema(&tx).await.is_none());
        assert!(matches!(schema_state(&tx).await, Err(Error::Schema)));
    }
    tx.rollback().await.unwrap();
    assert_eq!(current_schema(&db).await.as_deref(), Some("public"));
    assert_eq!(schema_state(&db).await.unwrap(), SchemaState::Absent);
    db.close().await.unwrap();
}

#[tokio::test]
#[ignore = "central only: fresh isolated WEFT_TEST_DATABASE_URL and weft-storage/postgres"]
async fn aborted_transaction_and_closed_connection_preserve_typed_sql_sources() {
    let db = fresh_database().await;
    let tx = transaction(&db, AccessMode::ReadWrite).await;
    assert!(
        tx.query_one(Query::select().expr(Expr::val(1).div(0)))
            .await
            .is_err()
    );
    let error = schema_state(&tx).await.unwrap_err();
    assert!(matches!(&error, Error::Sql(_)));
    assert!(std::error::Error::source(&error).is_some());
    tx.rollback().await.unwrap();
    assert_eq!(schema_state(&db).await.unwrap(), SchemaState::Absent);
    db.close_by_ref().await.unwrap();
    let error = schema_state(&db).await.unwrap_err();
    assert!(matches!(&error, Error::Sql(_)));
    assert!(std::error::Error::source(&error).is_some());
}
