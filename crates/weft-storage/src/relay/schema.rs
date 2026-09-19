use super::{MAX_RELAY_COMMANDS, MAX_RELAY_RETAINED_BYTES, entities::*};
use crate::{StoreError, repository::db};
use sea_orm::{
    ConnectionTrait, EntityTrait, QuerySelect, Schema, Set,
    sea_query::{Alias, Index, OnConflict},
};

pub(super) const SCHEMA_VERSION: i32 = 1;

pub(crate) async fn create_schema(connection: &impl ConnectionTrait) -> Result<(), StoreError> {
    let schema = Schema::new(connection.get_database_backend());
    for mut table in [
        schema.create_table_from_entity(metadata::Entity),
        schema.create_table_from_entity(command::Entity),
    ] {
        db!(connection.execute(table.if_not_exists()))?;
    }
    db!(metadata::Entity::insert(metadata::ActiveModel {
        id: Set(1),
        schema_version: Set(SCHEMA_VERSION),
        head: Set(0),
        commands: Set(0),
        retained_bytes: Set(0),
    })
    .on_conflict(
        OnConflict::column(metadata::Column::Id)
            .do_nothing()
            .to_owned()
    )
    .exec_without_returning(connection))?;
    db!(connection.execute(
        Index::create()
            .name("weft_relay_target_revision")
            .table(Alias::new("weft_relay_command"))
            .col(command::Column::AppId)
            .col(command::Column::WorkspaceId)
            .col(command::Column::TargetNodeId)
            .col(command::Column::Revision)
            .if_not_exists()
    ))?;
    Ok(())
}

pub(crate) async fn validate_schema(connection: &impl ConnectionTrait) -> Result<(), StoreError> {
    let row = db!(metadata::Entity::find_by_id(1).one(connection))
        .map_err(|_| StoreError::Schema)?
        .ok_or(StoreError::Schema)?;
    if row.schema_version != SCHEMA_VERSION
        || row.head < 0
        || !(0..=MAX_RELAY_COMMANDS).contains(&row.commands)
        || !(0..=MAX_RELAY_RETAINED_BYTES).contains(&row.retained_bytes)
    {
        return Err(StoreError::Schema);
    }
    db!(command::Entity::find().limit(1).all(connection)).map_err(|_| StoreError::Schema)?;
    Ok(())
}
