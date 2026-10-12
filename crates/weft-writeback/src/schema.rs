use crate::{
    Error, Result,
    entities::{operation, root, session},
    types::FORMAT,
};
use sea_orm::{
    ColumnTrait, Condition, ConnectionTrait, EntityName, EntityTrait, QueryFilter, QuerySelect,
    Schema,
    sea_query::{Alias, Expr, ExprTrait, Func, Index, Query},
};

#[cfg(test)]
mod optional_contracts;
mod postgres;

/// Structural facts about the optional node-local journal, not release authority.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SchemaState {
    /// The three names are absent from SQLite's catalog, or PostgreSQL's
    /// current-schema relation namespace. This does not grant release authority.
    Absent,
    /// All three are exact SQLite tables and passed the original FORMAT2 validator.
    /// Opaque payloads still require the original obligation readers.
    Present,
}

/// Observe the optional layout through a borrowed connection or transaction.
/// This performs no DDL, begins no transaction, and acquires no lifecycle fence.
/// SQLite release callers still own the final Immediate transaction and common
/// lifecycle/live-use fences. PostgreSQL only reports structural absence in
/// current_schema(), never a supported journal or concurrent-DDL exclusion.
/// Neither state grants role permission, coverage, or CAS release authority.
/// Other backends retain the original unsupported-backend error.
pub async fn schema_state(connection: &impl ConnectionTrait) -> Result<SchemaState> {
    if connection.get_database_backend() == sea_orm::DbBackend::Postgres {
        return postgres::schema_state(connection).await;
    }
    local_backend(connection)?;
    let names = [
        root::Entity.table_name(),
        session::Entity.table_name(),
        operation::Entity.table_name(),
    ];
    let rows = connection
        .query_all(
            Query::select()
                .columns([Alias::new("name"), Alias::new("type")])
                .from(Alias::new("sqlite_schema"))
                // SQLite resolves names without ASCII case sensitivity. A case
                // alias is occupied, but is not an accepted exact module table.
                .and_where(Func::lower(Expr::col(Alias::new("name"))).is_in(names))
                .limit(4),
        )
        .await?;
    if rows.is_empty() {
        return Ok(SchemaState::Absent);
    }
    if rows.len() != names.len() {
        return Err(Error::Schema);
    }
    let mut seen = [false; 3];
    for row in rows {
        let name: String = row.try_get("", "name")?;
        let kind: String = row.try_get("", "type")?;
        let Some(index) = names.iter().position(|expected| *expected == name) else {
            return Err(Error::Schema);
        };
        if kind != "table" || std::mem::replace(&mut seen[index], true) {
            return Err(Error::Schema);
        }
    }
    validate_schema(connection).await?;
    Ok(SchemaState::Present)
}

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
    for (name, hash) in [
        (
            "weft_writeback_recovery_source",
            session::Column::RecoverySourceHash,
        ),
        (
            "weft_writeback_pending_file",
            session::Column::PendingFileHash,
        ),
    ] {
        connection
            .execute(
                Index::create()
                    .name(name)
                    .table(session::Entity)
                    .col(hash)
                    .col(session::Column::RootId)
                    .col(session::Column::SessionId),
            )
            .await?;
    }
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
    // Resolve every required FORMAT2 column even for an empty old journal,
    // without loading an unrelated opaque session or operation payload.
    session::Entity::find().limit(0).all(connection).await?;
    operation::Entity::find().limit(0).all(connection).await?;
    Ok(())
}

pub(crate) fn local_backend(connection: &impl ConnectionTrait) -> Result<()> {
    if connection.get_database_backend() != sea_orm::DbBackend::Sqlite {
        return Err(Error::Invalid("writeback requires node-local SQLite"));
    }
    Ok(())
}
