use super::{ItemError, ItemResult, entities::*};
use crate::repository::db;
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseTransaction, DbBackend, EntityTrait, QueryFilter,
    QuerySelect, Schema,
    sea_query::{Alias, ColumnDef, Expr, ExprTrait, Func, Index, Query, Table},
};

pub(super) const SCHEMA_VERSION: i32 = 10;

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
    let schema = Schema::new(tx.get_database_backend());
    for table in [
        schema.create_table_from_entity(space::Entity),
        schema.create_table_from_entity(shard::Entity),
        schema.create_table_from_entity(operation::Entity),
        schema.create_table_from_entity(chunk::Entity),
        schema.create_table_from_entity(item::Entity),
        schema.create_table_from_entity(edge::Entity),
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
            "weft_item_native",
            "weft_item",
            vec!["app_id", "workspace_id", "doc_id", "native_id"],
            true,
        ),
        (
            "weft_item_title",
            "weft_item",
            vec!["app_id", "workspace_id", "alive", "title_sort", "item_id"],
            false,
        ),
        (
            "weft_item_visible",
            "weft_item",
            vec!["app_id", "workspace_id", "alive", "item_id"],
            false,
        ),
        (
            "weft_item_edge_native",
            "weft_item_edge",
            vec!["app_id", "workspace_id", "doc_id", "native_id"],
            true,
        ),
        (
            "weft_item_edge_anchor",
            "weft_item_edge",
            vec!["app_id", "workspace_id", "doc_id", "anchor_id"],
            true,
        ),
        (
            "weft_item_edge_reference",
            "weft_item_edge",
            vec!["app_id", "workspace_id", "doc_id", "reference_id"],
            true,
        ),
        (
            "weft_item_children",
            "weft_item_edge",
            vec![
                "app_id",
                "workspace_id",
                "parent_id",
                "relation",
                "alive",
                "position",
                "edge_sort",
            ],
            false,
        ),
        (
            "weft_item_parents",
            "weft_item_edge",
            vec![
                "app_id",
                "workspace_id",
                "child_id",
                "relation",
                "alive",
                "edge_id",
            ],
            false,
        ),
        (
            "weft_item_relation",
            "weft_item_edge",
            vec!["app_id", "workspace_id", "relation", "edge_id"],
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
            vec!["file_hash", "app_id", "workspace_id", "item_id"],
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
    super::graph_schema::create_schema(tx).await?;
    super::retained_inputs::create_schema(tx).await?;
    Ok(())
}

pub async fn validate_schema(conn: &impl ConnectionTrait) -> ItemResult<()> {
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
