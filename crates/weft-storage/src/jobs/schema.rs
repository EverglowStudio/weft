use super::{
    MAX_JOBS,
    entities::{job, placement, quota, target},
};
use crate::{StoreError, repository::db};
use sea_orm::{
    ConnectionTrait, EntityTrait, QuerySelect, Schema, Set,
    sea_query::{Index, OnConflict},
};

const SCHEMA_VERSION: i32 = 1;

/// Initialize only within the platform's empty-database bootstrap transaction.
pub async fn create_schema(connection: &impl ConnectionTrait) -> Result<(), StoreError> {
    let schema = Schema::new(connection.get_database_backend());
    for mut statement in [
        schema.create_table_from_entity(job::Entity),
        schema.create_table_from_entity(target::Entity),
        schema.create_table_from_entity(placement::Entity),
        schema.create_table_from_entity(quota::Entity),
    ] {
        db!(connection.execute(statement.if_not_exists()))?;
    }
    db!(connection.execute(
        Index::create()
            .if_not_exists()
            .name("weft_ingest_stage_lookup")
            .table(target::Entity)
            .col(target::Column::StageName)
    ))?;
    db!(connection.execute(
        Index::create()
            .if_not_exists()
            .name("weft_ingest_target_work")
            .table(target::Entity)
            .col(target::Column::Namespace)
            .col(target::Column::CommandId)
            .col(target::Column::ItemId)
            .col(target::Column::TargetKey)
    ))?;
    db!(connection.execute(
        Index::create()
            .if_not_exists()
            .name("weft_ingest_directory_work")
            .table(target::Entity)
            .col(target::Column::Namespace)
            .col(target::Column::CommandId)
            .col(target::Column::Directory)
            .col(target::Column::Enumerated)
            .col(target::Column::TargetKey)
    ))?;
    db!(connection.execute(
        Index::create()
            .if_not_exists()
            .name("weft_ingest_placement_work")
            .table(placement::Entity)
            .col(placement::Column::Namespace)
            .col(placement::Column::CommandId)
            .col(placement::Column::EdgeId)
            .col(placement::Column::TargetKey)
    ))?;
    db!(quota::Entity::insert(quota::ActiveModel {
        id: Set(1),
        schema_version: Set(SCHEMA_VERSION),
        accepted: Set(0),
    })
    .on_conflict(
        OnConflict::column(quota::Column::Id)
            .do_nothing()
            .to_owned()
    )
    .exec_without_returning(connection))?;
    Ok(())
}

pub async fn validate_schema(connection: &impl ConnectionTrait) -> Result<(), StoreError> {
    let quota = db!(quota::Entity::find_by_id(1).one(connection))
        .map_err(|_| StoreError::Schema)?
        .ok_or(StoreError::Schema)?;
    if quota.schema_version != SCHEMA_VERSION || !(0..=MAX_JOBS as i32).contains(&quota.accepted) {
        return Err(StoreError::Schema);
    }
    db!(job::Entity::find().limit(1).all(connection)).map_err(|_| StoreError::Schema)?;
    db!(target::Entity::find().limit(1).all(connection)).map_err(|_| StoreError::Schema)?;
    db!(placement::Entity::find().limit(1).all(connection)).map_err(|_| StoreError::Schema)?;
    Ok(())
}
