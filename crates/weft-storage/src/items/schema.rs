use super::{ItemError, ItemResult, entities::*};
use crate::repository::db;
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseTransaction, EntityTrait, QueryFilter, QuerySelect,
    Schema,
    sea_query::{Alias, Index},
};

pub(super) const SCHEMA_VERSION: i32 = 5;

pub async fn create_schema(tx: &DatabaseTransaction) -> ItemResult<()> {
    let schema = Schema::new(tx.get_database_backend());
    for mut table in [
        schema.create_table_from_entity(space::Entity),
        schema.create_table_from_entity(update::Entity),
        schema.create_table_from_entity(item::Entity),
        schema.create_table_from_entity(edge::Entity),
        schema.create_table_from_entity(local_file::Entity),
        schema.create_table_from_entity(body_state::Entity),
        schema.create_table_from_entity(body_update::Entity),
        schema.create_table_from_entity(body_clock::Entity),
    ] {
        db!(tx.execute(table.if_not_exists()))?;
    }
    for (name, table, columns, unique) in [
        (
            "weft_item_batch_id",
            "weft_item_update",
            vec!["app_id", "workspace_id", "batch_id"],
            true,
        ),
        (
            "weft_item_raw_hash",
            "weft_item_update",
            vec!["app_id", "workspace_id", "raw_hash"],
            false,
        ),
        (
            "weft_item_command",
            "weft_item_update",
            vec!["app_id", "workspace_id", "command_id"],
            true,
        ),
        (
            "weft_item_tail",
            "weft_item_update",
            vec!["app_id", "workspace_id", "checkpointed", "sequence"],
            false,
        ),
        (
            "weft_item_pending",
            "weft_item_update",
            vec!["app_id", "workspace_id", "applied", "sequence"],
            false,
        ),
        (
            "weft_item_visible",
            "weft_item",
            vec!["app_id", "workspace_id", "alive", "item_id"],
            false,
        ),
        (
            "weft_item_children",
            "weft_item_edge",
            vec![
                "app_id",
                "workspace_id",
                "parent_id",
                "visible",
                "position_prefix",
            ],
            false,
        ),
        (
            "weft_item_parents",
            "weft_item_edge",
            vec!["app_id", "workspace_id", "child_id", "visible", "edge_id"],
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
        index.name(name).table(Alias::new(table)).if_not_exists();
        for column in columns {
            index.col(Alias::new(column));
        }
        if unique {
            index.unique();
        }
        db!(tx.execute(&index))?;
    }
    Ok(())
}

pub async fn validate_schema(conn: &impl ConnectionTrait) -> ItemResult<()> {
    db!(space::Entity::find().limit(1).all(conn)).map_err(|_| ItemError::Schema)?;
    db!(update::Entity::find().limit(1).all(conn)).map_err(|_| ItemError::Schema)?;
    db!(item::Entity::find().limit(1).all(conn)).map_err(|_| ItemError::Schema)?;
    db!(edge::Entity::find().limit(1).all(conn)).map_err(|_| ItemError::Schema)?;
    db!(local_file::Entity::find().limit(1).all(conn)).map_err(|_| ItemError::Schema)?;
    db!(body_state::Entity::find().limit(1).all(conn)).map_err(|_| ItemError::Schema)?;
    db!(body_update::Entity::find().limit(1).all(conn)).map_err(|_| ItemError::Schema)?;
    db!(body_clock::Entity::find().limit(1).all(conn)).map_err(|_| ItemError::Schema)?;
    if db!(space::Entity::find()
        .filter(space::Column::SchemaVersion.ne(SCHEMA_VERSION))
        .one(conn))?
    .is_some()
    {
        return Err(ItemError::Schema);
    }
    if db!(body_state::Entity::find()
        .filter(body_state::Column::SchemaVersion.ne(super::ITEM_BODY_SCHEMA_VERSION as i32))
        .one(conn))?
    .is_some()
    {
        return Err(ItemError::Schema);
    }
    Ok(())
}
