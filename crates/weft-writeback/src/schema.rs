use crate::{
    Error, Result,
    entities::{operation, root, session},
    types::FORMAT,
};
use sea_orm::{
    ColumnTrait, Condition, ConnectionTrait, EntityTrait, QueryFilter, QuerySelect, Schema,
    sea_query::Index,
};

/// An explicit new-module bootstrap hook. The host owns the surrounding
/// transaction and platform schema selection; runtime open never migrates data.
pub async fn create_schema(connection: &impl ConnectionTrait) -> Result<()> {
    local_backend(connection)?;
    let schema = Schema::new(connection.get_database_backend());
    for statement in [
        schema.create_table_from_entity(root::Entity),
        schema.create_table_from_entity(session::Entity),
        schema.create_table_from_entity(operation::Entity),
    ] {
        // Intentionally no IF NOT EXISTS: callers must choose fresh creation or
        // validation explicitly instead of silently extending an unknown layout.
        connection.execute(&statement).await?;
    }
    connection
        .execute(
            Index::create()
                .name("weft_writeback_canonical")
                .table(session::Entity)
                .col(session::Column::RootId)
                .col(session::Column::AppId)
                .col(session::Column::WorkspaceId)
                .col(session::Column::CanonicalItemId),
        )
        .await?;
    Ok(())
}

pub async fn validate_schema(connection: &impl ConnectionTrait) -> Result<()> {
    local_backend(connection)?;
    if root::Entity::find()
        .filter(
            Condition::any()
                .add(root::Column::Format.ne(FORMAT as i32))
                .add(root::Column::ChargedBytes.lt(0))
                .add(root::Column::Sessions.lt(0)),
        )
        .one(connection)
        .await?
        .is_some()
    {
        return Err(Error::Schema);
    }
    session::Entity::find().limit(1).all(connection).await?;
    operation::Entity::find().limit(1).all(connection).await?;
    Ok(())
}

pub(crate) fn local_backend(connection: &impl ConnectionTrait) -> Result<()> {
    if connection.get_database_backend() != sea_orm::DbBackend::Sqlite {
        return Err(Error::Invalid("writeback requires node-local SQLite"));
    }
    Ok(())
}
