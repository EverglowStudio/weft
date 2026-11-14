use super::{ItemError, ItemResult, entities::*};
use crate::repository::db;
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseTransaction, DbBackend, EntityTrait, QueryFilter,
    QuerySelect, Schema,
    sea_query::{
        Alias, ColumnDef, ConditionalStatement, Expr, ExprTrait, Func, Index, Query, Table,
        TableCreateStatement,
    },
};

pub(super) const SCHEMA_VERSION: i32 = 13;

pub async fn create_schema(tx: &DatabaseTransaction) -> ItemResult<()> {
    let mut tables = Query::select();
    if tx.get_database_backend() == DbBackend::Sqlite {
        tables
            .column(Alias::new("name"))
            .from(Alias::new("sqlite_schema"))
            .and_where(Expr::col(Alias::new("name")).eq("weft_item_space"));
    } else {
        tables
            .column(Alias::new("table_name"))
            .from((Alias::new("information_schema"), Alias::new("tables")))
            .and_where(
                Expr::col(Alias::new("table_schema")).eq(Func::cust(Alias::new("current_schema"))),
            )
            .and_where(Expr::col(Alias::new("table_name")).eq("weft_item_space"));
    }
    // Reject old layouts, including empty layouts, before any Item DDL. There is no migration.
    if db!(tx.query_one(&tables))?.is_some() {
        validate_schema(tx).await?;
        return create_query_accelerators(tx).await;
    }
    super::physical_keys::create_schema(tx).await?;
    let schema = Schema::new(tx.get_database_backend());
    let mut item_table = owner_table(
        schema.create_table_from_entity(item::Entity),
        tx.get_database_backend(),
    )?;
    item_table.check(super::physical_keys::uuid_check(
        tx.get_database_backend(),
        Expr::col(item::Column::ItemId),
    ));
    let mut edge_table = owner_table(
        schema.create_table_from_entity(edge::Entity),
        tx.get_database_backend(),
    )?;
    for column in [
        edge::Column::EdgeId,
        edge::Column::ParentId,
        edge::Column::ChildId,
    ] {
        edge_table.check(super::physical_keys::uuid_check(
            tx.get_database_backend(),
            Expr::col(column),
        ));
    }
    for table in [
        schema.create_table_from_entity(space::Entity),
        schema.create_table_from_entity(shard::Entity),
        schema.create_table_from_entity(operation::Entity),
        schema.create_table_from_entity(chunk::Entity),
        item_table,
        edge_table,
        schema.create_table_from_entity(local_file::Entity),
        schema.create_table_from_entity(body_state::Entity),
        schema.create_table_from_entity(body_update::Entity),
        schema.create_table_from_entity(body_clock::Entity),
    ] {
        db!(tx.execute(&table))?;
    }
    if tx.get_database_backend() == DbBackend::Postgres {
        // New tables only: retain out-of-line TOAST storage without compression.
        let external = Table::alter()
            .table(shard::Entity)
            .modify_column(
                ColumnDef::new(shard::Column::Snapshot)
                    .extra("ALTER COLUMN \"snapshot\" SET STORAGE EXTERNAL"),
            )
            .to_owned();
        db!(tx.execute(&external))?;
    }
    for (name, table, columns, unique) in [
        (
            "weft_item_sequence",
            "weft_item_operation",
            vec!["app_id", "workspace_id", "sequence"],
            true,
        ),
        (
            "weft_item_change",
            "weft_item_operation",
            vec!["app_id", "workspace_id", "change_sequence"],
            true,
        ),
        (
            "weft_item_command",
            "weft_item_operation",
            vec!["app_id", "workspace_id", "command_id"],
            true,
        ),
        (
            "weft_item_writer",
            "weft_item_operation",
            vec!["app_id", "workspace_id", "writer", "counter"],
            true,
        ),
        (
            "weft_item_pending",
            "weft_item_operation",
            vec!["app_id", "workspace_id", "applied", "batch_id"],
            false,
        ),
        (
            "weft_item_allocate",
            "weft_item_shard",
            vec![
                "app_id",
                "workspace_id",
                "kind",
                "allocation_owner",
                "records",
                "doc_id",
            ],
            false,
        ),
        (
            "weft_item_natural",
            "weft_item",
            vec!["space_id", "item_id"],
            true,
        ),
        (
            "weft_item_edge_natural",
            "weft_item_edge",
            vec!["space_id", "edge_id"],
            true,
        ),
        (
            "weft_item_native",
            "weft_item",
            vec!["space_id", "doc_id", "native_id"],
            true,
        ),
        (
            "weft_item_title",
            "weft_item",
            vec!["space_id", "alive", "title_sort", "item_id"],
            false,
        ),
        (
            "weft_item_visible",
            "weft_item",
            vec!["space_id", "alive", "item_id"],
            false,
        ),
        (
            "weft_item_edge_native",
            "weft_item_edge",
            vec!["space_id", "doc_id", "native_id"],
            true,
        ),
        (
            "weft_item_edge_anchor",
            "weft_item_edge",
            vec!["space_id", "doc_id", "anchor_id"],
            true,
        ),
        (
            "weft_item_edge_reference",
            "weft_item_edge",
            vec!["space_id", "doc_id", "reference_id"],
            true,
        ),
        (
            "weft_item_children",
            "weft_item_edge",
            vec![
                "space_id",
                "parent_id",
                "relation_id",
                "alive",
                "position",
                "edge_id",
                "child_id",
            ],
            false,
        ),
        (
            "weft_item_parents",
            "weft_item_edge",
            vec![
                "space_id",
                "child_id",
                "relation_id",
                "alive",
                "edge_id",
                "parent_id",
            ],
            false,
        ),
        (
            "weft_item_relation",
            "weft_item_edge",
            vec!["space_id", "relation_id", "edge_id"],
            false,
        ),
        (
            "weft_item_relation_children",
            "weft_item_edge",
            vec![
                "space_id",
                "relation_id",
                "alive",
                "parent_id",
                "child_id",
                "edge_id",
            ],
            false,
        ),
        (
            "weft_item_fragment_doc",
            "weft_item_fragment_chunk",
            vec!["app_id", "workspace_id", "doc_id", "batch_id", "offset"],
            false,
        ),
        (
            "weft_item_hash_obligation",
            "weft_item",
            vec!["file_hash", "space_id", "item_id"],
            false,
        ),
        (
            "weft_item_local_hash_obligation",
            "weft_item_local_file",
            vec!["hash", "app_id", "workspace_id", "item_id"],
            false,
        ),
        (
            "weft_item_selected",
            "weft_item_local_file",
            vec!["selected", "app_id", "workspace_id"],
            false,
        ),
        (
            "weft_item_body_batch",
            "weft_item_body_update",
            vec!["app_id", "workspace_id", "item_id", "batch_id"],
            true,
        ),
        (
            "weft_item_body_command",
            "weft_item_body_update",
            vec!["app_id", "workspace_id", "item_id", "command_id"],
            true,
        ),
        (
            "weft_item_body_tail",
            "weft_item_body_update",
            vec![
                "app_id",
                "workspace_id",
                "item_id",
                "checkpointed",
                "sequence",
            ],
            false,
        ),
        (
            "weft_item_body_selected",
            "weft_item_body_state",
            vec!["app_id", "workspace_id", "selected", "item_id"],
            false,
        ),
        (
            "weft_item_body_changes",
            "weft_item_body_state",
            vec!["app_id", "workspace_id", "change_position"],
            false,
        ),
    ] {
        let mut index = Index::create();
        index.name(name).table(Alias::new(table));
        for column in columns {
            index.col(Alias::new(column));
        }
        if unique {
            index.unique();
        }
        db!(tx.execute(&index))?;
    }
    super::graph_index::create_schema(tx).await?;
    let property_owner = Index::create()
        .name("weft_item_property_item_owner_path")
        .table(Alias::new("weft_item_property"))
        .col(Alias::new("space_id"))
        .col(Alias::new("owner_key"))
        .col(Alias::new("path_id"))
        .col(Alias::new("value_kind"))
        .and_where(
            Expr::col(Alias::new("owner_kind")).eq(super::physical_keys::OwnerKind::Item.as_i64()),
        )
        .to_owned();
    db!(tx.execute(&property_owner))?;
    super::graph_schema::create_schema(tx).await?;
    super::retained_inputs::create_schema(tx).await?;
    create_query_accelerators(tx).await
}

/// Optional indexes over the validated v13 layout. No new tables or persisted
/// projections: fresh databases and existing valid layouts receive the same DDL.
async fn create_query_accelerators(tx: &DatabaseTransaction) -> ItemResult<()> {
    for index in query_accelerator_indexes(tx.get_database_backend()) {
        db!(tx.execute_raw(index))?;
    }
    Ok(())
}

fn query_accelerator_indexes(backend: DbBackend) -> [sea_orm::Statement; 4] {
    [
        ("weft_item_property", "path_leaf"),
        ("weft_item_property_history", "path_leaf"),
        ("weft_item_property", "value_prefix"),
        ("weft_item_property_history", "value_prefix"),
    ]
    .map(|(table, suffix)| {
        let mut index = Index::create();
        index
            .if_not_exists()
            .name(format!("{table}_{suffix}"))
            .table(Alias::new(table))
            .col(Alias::new("space_id"))
            .col(Alias::new("path_id"))
            .col(Alias::new("value_kind"));
        if suffix == "path_leaf" {
            index.col(super::path_leaf::index_key(
                backend,
                Expr::col(Alias::new("value_data")),
            ));
        } else {
            index.col(Alias::new("value_key"));
        }
        let index = index
            .col(Alias::new("owner_kind"))
            .col(Alias::new("owner_key"))
            .to_owned();
        if backend == DbBackend::Sqlite && suffix == "path_leaf" {
            // SeaQuery 1.0.2's SQLite IndexBuilder panics on expression columns.
            // Its PostgreSQL index renderer supports them, and this restricted
            // CREATE INDEX syntax is identical on SQLite. The expression above
            // still uses SQLite functions and only literal scalar constants.
            sea_orm::Statement::from_string(
                backend,
                index.to_string(sea_orm::sea_query::PostgresQueryBuilder),
            )
        } else {
            backend.build(&index)
        }
    })
}

pub async fn validate_schema(conn: &impl ConnectionTrait) -> ItemResult<()> {
    super::physical_keys::validate_schema(conn).await?;
    super::graph_index::validate_schema(conn).await?;
    super::graph_schema::validate_schema(conn).await?;
    // LIMIT 0 checks column existence without loading a checkpoint or body payload.
    macro_rules! check { ($($entity:ident),+) => { $(
        db!($entity::Entity::find().limit(0).all(conn)).map_err(|_| ItemError::Schema)?;
    )+ }; }
    check!(
        space,
        shard,
        operation,
        chunk,
        item,
        edge,
        local_file,
        body_state,
        body_update,
        body_clock
    );
    if db!(space::Entity::find()
        .filter(space::Column::SchemaVersion.ne(SCHEMA_VERSION))
        .one(conn))?
    .is_some()
        || db!(body_state::Entity::find()
            .select_only()
            .column(body_state::Column::ItemId)
            .filter(body_state::Column::SchemaVersion.ne(super::ITEM_BODY_SCHEMA_VERSION as i32))
            .into_tuple::<String>()
            .one(conn))?
        .is_some()
    {
        return Err(ItemError::Schema);
    }
    super::retained_inputs::validate_schema(conn).await?;
    Ok(())
}

/// Override only the local PK: ORM auto_increment otherwise emits BIGSERIAL on PG.
/// SQLite requires the exact INTEGER type to alias rowid; no AUTOINCREMENT is needed.
fn owner_table(
    table: TableCreateStatement,
    backend: DbBackend,
) -> ItemResult<TableCreateStatement> {
    let mut create = Table::create();
    create.table(table.get_table_name().cloned().ok_or(ItemError::Schema)?);
    for column in table.get_columns() {
        if column.get_column_name() == "local_id" {
            let mut local = ColumnDef::new(Alias::new("local_id"));
            match backend {
                DbBackend::Sqlite => {
                    local.integer();
                }
                DbBackend::Postgres => {
                    local.big_integer().extra("GENERATED ALWAYS AS IDENTITY");
                }
                _ => return Err(ItemError::Schema),
            }
            create.col(
                local
                    .not_null()
                    .primary_key()
                    .check(Expr::col(Alias::new("local_id")).gt(0_i64)),
            );
        } else {
            create.col(column.clone());
        }
    }
    Ok(create)
}

#[cfg(test)]
mod owner_layout_tests {
    use super::*;
    use sea_orm::sea_query::{ColumnType, PostgresQueryBuilder, SqliteQueryBuilder};

    #[cfg(not(target_arch = "wasm32"))]
    #[tokio::test]
    async fn accelerators_are_added_to_valid_v13_only() {
        use sea_orm::TransactionTrait;
        let store = crate::Store::open("sqlite::memory:").await.unwrap();
        let tx = store.connection.begin().await.unwrap();
        let names = [
            "weft_item_property_path_leaf",
            "weft_item_property_history_path_leaf",
            "weft_item_property_value_prefix",
            "weft_item_property_history_value_prefix",
        ];
        let lookup = Query::select()
            .column(Alias::new("name"))
            .from(Alias::new("sqlite_schema"))
            .and_where(Expr::col(Alias::new("type")).eq("index"))
            .and_where(Expr::col(Alias::new("name")).is_in(names))
            .to_owned();
        assert_eq!(tx.query_all(&lookup).await.unwrap().len(), 4);
        for name in names {
            tx.execute(&Index::drop().name(name).to_owned())
                .await
                .unwrap();
        }
        validate_schema(&tx).await.unwrap();
        assert!(tx.query_all(&lookup).await.unwrap().is_empty());
        create_schema(&tx).await.unwrap();
        create_schema(&tx).await.unwrap();
        assert_eq!(tx.query_all(&lookup).await.unwrap().len(), 4);

        // Even an empty incompatible layout must fail validation before any
        // accelerator is created; this is not an implicit schema repair path.
        for name in names {
            tx.execute(&Index::drop().name(name).to_owned())
                .await
                .unwrap();
        }
        tx.execute(
            &Table::drop()
                .table(Alias::new("weft_item_property_history"))
                .to_owned(),
        )
        .await
        .unwrap();
        assert!(matches!(create_schema(&tx).await, Err(ItemError::Schema)));
        assert!(tx.query_all(&lookup).await.unwrap().is_empty());
        tx.rollback().await.unwrap();
        store.close().await.unwrap();
    }

    #[test]
    fn path_leaf_indexes_share_the_query_expression_on_both_tables() {
        for backend in [DbBackend::Sqlite, DbBackend::Postgres] {
            let expression = Query::select()
                .expr(super::super::path_leaf::index_key(
                    backend,
                    Expr::col(Alias::new("value_data")),
                ))
                .to_owned();
            let expression = backend.build(&expression).sql;
            let expression = expression.strip_prefix("SELECT ").unwrap();
            for (index, name) in query_accelerator_indexes(backend).iter().zip([
                "weft_item_property_path_leaf",
                "weft_item_property_history_path_leaf",
                "weft_item_property_value_prefix",
                "weft_item_property_history_value_prefix",
            ]) {
                let sql = &index.sql;
                assert!(sql.contains(&format!("IF NOT EXISTS \"{name}\"")), "{sql}");
                if name.ends_with("path_leaf") {
                    assert!(sql.contains(expression), "{sql}");
                } else {
                    assert!(
                        sql.contains("\"value_kind\", \"value_key\", \"owner_kind\""),
                        "{sql}"
                    );
                }
                assert!(
                    sql.contains("\"space_id\", \"path_id\", \"value_kind\","),
                    "{sql}"
                );
                assert!(sql.ends_with("\"owner_kind\", \"owner_key\")"), "{sql}");
            }
        }
    }

    #[test]
    fn owner_primary_keys_have_backend_specific_generation() {
        for backend in [DbBackend::Sqlite, DbBackend::Postgres] {
            let schema = Schema::new(backend);
            for table in [
                schema.create_table_from_entity(item::Entity),
                schema.create_table_from_entity(edge::Entity),
            ] {
                let table = owner_table(table, backend).unwrap();
                let local = table
                    .get_columns()
                    .iter()
                    .find(|column| column.get_column_name() == "local_id")
                    .unwrap();
                assert_eq!(
                    local.get_column_type(),
                    Some(&match backend {
                        DbBackend::Sqlite => ColumnType::Integer,
                        DbBackend::Postgres => ColumnType::BigInteger,
                        _ => unreachable!(),
                    })
                );
                let sql = match backend {
                    DbBackend::Sqlite => table.to_string(SqliteQueryBuilder),
                    DbBackend::Postgres => table.to_string(PostgresQueryBuilder),
                    _ => unreachable!(),
                };
                eprintln!("{backend:?}: {sql}");
                if backend == DbBackend::Sqlite {
                    assert!(
                        sql.contains("\"local_id\" integer NOT NULL PRIMARY KEY"),
                        "{sql}"
                    );
                    assert!(!sql.to_ascii_uppercase().contains("AUTOINCREMENT"), "{sql}");
                } else {
                    assert!(sql.contains("\"local_id\" bigint"), "{sql}");
                    assert_eq!(
                        sql.matches("GENERATED ALWAYS AS IDENTITY").count(),
                        1,
                        "{sql}"
                    );
                    assert!(!sql.to_ascii_uppercase().contains("SERIAL"), "{sql}");
                }
            }
        }
    }
}
