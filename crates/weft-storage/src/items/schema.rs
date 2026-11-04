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
        return validate_schema(tx).await;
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
    Ok(())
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
