use super::{MAX_RELAY_COMMANDS, MAX_RELAY_RETAINED_BYTES, entities::*};
use crate::{StoreError, repository::db, schema::ProductSchema};
use sea_orm::{ConnectionTrait, DatabaseTransaction, EntityTrait};

pub(super) const SCHEMA_VERSION: i32 = 1;

fn layout(conn: &impl ConnectionTrait) -> ProductSchema {
    ProductSchema::new(
        conn.get_database_backend(),
        "weft_relay_",
        SCHEMA_VERSION,
        metadata::Entity,
        "schema_version",
    )
    .table(command::Entity)
    .index(
        "weft_relay_target_revision",
        "weft_relay_command",
        &["app_id", "workspace_id", "target_node_id", "revision"],
        false,
    )
}

pub(crate) async fn create_schema(tx: &DatabaseTransaction) -> Result<(), StoreError> {
    layout(tx)
        .initialize(
            tx,
            &[
                ("head", 0i64.into()),
                ("commands", 0i64.into()),
                ("retained_bytes", 0i64.into()),
            ],
        )
        .await
}

pub(crate) async fn validate_schema(connection: &impl ConnectionTrait) -> Result<(), StoreError> {
    layout(connection).validate(connection).await?;
    let row = db!(metadata::Entity::find_by_id(1).one(connection))
        .map_err(|_| StoreError::Schema)?
        .ok_or(StoreError::Schema)?;
    if row.head < 0
        || !(0..=MAX_RELAY_COMMANDS).contains(&row.commands)
        || !(0..=MAX_RELAY_RETAINED_BYTES).contains(&row.retained_bytes)
    {
        return Err(StoreError::Schema);
    }
    Ok(())
}
