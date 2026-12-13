use super::{
    MAX_ARCHIVE_ROWS, MAX_JOBS,
    entities::{delivery, job, object, placement, publication_placement, quota, scope, target},
};
use sea_orm::{
    ConnectionTrait, DbBackend, EntityTrait, QuerySelect, Schema, Set,
    sea_query::{Alias, Expr, ExprTrait, Func, Index, OnConflict, Query},
};
use weft_storage::{StoreError, db};

const SCHEMA_VERSION: i32 = 13;

/// Bootstrap the ingestion domain in the host transaction. An existing domain is validated.
pub async fn create_schema(connection: &impl ConnectionTrait) -> Result<(), StoreError> {
    let mut existing = Query::select();
    existing.expr(Expr::val(1)).limit(1);
    if connection.get_database_backend() == DbBackend::Sqlite {
        existing
            .from(Alias::new("sqlite_schema"))
            .and_where(Expr::col(Alias::new("type")).eq("table"))
            .and_where(Expr::col(Alias::new("name")).eq("weft_ingest_quota"));
    } else {
        existing
            .from((Alias::new("information_schema"), Alias::new("tables")))
            .and_where(
                Expr::col(Alias::new("table_schema")).eq(Func::cust(Alias::new("current_schema"))),
            )
            .and_where(Expr::col(Alias::new("table_name")).eq("weft_ingest_quota"));
    }
    if db!(connection.query_one(&existing))?.is_some() {
        return validate_schema(connection).await;
    }
    let schema = Schema::new(connection.get_database_backend());
    for mut statement in [
        schema.create_table_from_entity(job::Entity),
        schema.create_table_from_entity(target::Entity),
        schema.create_table_from_entity(placement::Entity),
        schema.create_table_from_entity(delivery::Entity),
        schema.create_table_from_entity(quota::Entity),
        schema.create_table_from_entity(scope::Entity),
        schema.create_table_from_entity(object::Entity),
        schema.create_table_from_entity(publication_placement::Entity),
    ] {
        db!(connection.execute(statement.if_not_exists()))?;
    }
    db!(connection.execute(
        Index::create()
            .if_not_exists()
            .unique()
            .name("weft_ingest_delivery_target")
            .table(delivery::Entity)
            .col(delivery::Column::Namespace)
            .col(delivery::Column::JobCommandId)
            .col(delivery::Column::TargetKey)
    ))?;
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
    for (name, table, columns) in [
        (
            "weft_ingest_file_projection",
            "weft_ingest_target",
            vec![
                "namespace",
                "command_id",
                "projectable",
                "projected",
                "target_key",
            ],
        ),
        (
            "weft_ingest_target_checkpoint",
            "weft_ingest_target",
            vec!["namespace", "command_id", "checkpoint_position"],
        ),
        (
            "weft_ingest_target_hash",
            "weft_ingest_target",
            vec!["file_hash", "namespace", "command_id", "target_key"],
        ),
        (
            "weft_ingest_target_unresolved",
            "weft_ingest_target",
            vec![
                "file_hash",
                "directory",
                "enumerated",
                "namespace",
                "command_id",
                "target_key",
            ],
        ),
        (
            "weft_publication_object_hash",
            "weft_publication_object",
            vec![
                "file_hash",
                "kind",
                "namespace",
                "publication_scope",
                "target_key",
            ],
        ),
        (
            "weft_publication_object_item",
            "weft_publication_object",
            vec!["item_id", "namespace", "publication_scope", "target_key"],
        ),
        (
            "weft_ingest_job_unresolved",
            "weft_ingest_job",
            vec!["root_target", "namespace", "command_id"],
        ),
    ] {
        let mut index = Index::create();
        index.name(name).table(Alias::new(table)).if_not_exists();
        for column in columns {
            index.col(Alias::new(column));
        }
        db!(connection.execute(&index))?;
    }
    db!(quota::Entity::insert(quota::ActiveModel {
        id: Set(1),
        schema_version: Set(SCHEMA_VERSION),
        accepted: Set(0),
        archived_rows: Set(0),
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
    if quota.schema_version != SCHEMA_VERSION
        || !(0..=MAX_JOBS as i32).contains(&quota.accepted)
        || !(0..=MAX_ARCHIVE_ROWS as i32).contains(&quota.archived_rows)
    {
        return Err(StoreError::Schema);
    }
    db!(job::Entity::find().limit(1).all(connection)).map_err(|_| StoreError::Schema)?;
    db!(target::Entity::find().limit(1).all(connection)).map_err(|_| StoreError::Schema)?;
    db!(placement::Entity::find().limit(1).all(connection)).map_err(|_| StoreError::Schema)?;
    db!(delivery::Entity::find().limit(1).all(connection)).map_err(|_| StoreError::Schema)?;
    db!(scope::Entity::find().limit(1).all(connection)).map_err(|_| StoreError::Schema)?;
    db!(object::Entity::find().limit(1).all(connection)).map_err(|_| StoreError::Schema)?;
    db!(publication_placement::Entity::find()
        .limit(1)
        .all(connection))
    .map_err(|_| StoreError::Schema)?;
    Ok(())
}
