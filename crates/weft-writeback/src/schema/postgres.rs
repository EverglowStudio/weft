use super::SchemaState;
use crate::{
    Error, Result,
    entities::{operation, root, session},
};
use sea_orm::{
    Condition, ConnectionTrait, EntityName,
    sea_query::{Alias, Expr, ExprTrait, Func, JoinType, Query},
};

#[cfg(test)]
mod contracts;

/// Only the selected PostgreSQL relation namespace is observed. pg_class covers
/// all relation kinds without information_schema's object/privilege filtering.
/// This does not validate a journal, inspect other search_path namespaces, or
/// protect against concurrent DDL after this statement's snapshot.
pub(super) async fn schema_state(connection: &impl ConnectionTrait) -> Result<SchemaState> {
    let names = [
        root::Entity.table_name(),
        session::Entity.table_name(),
        operation::Entity.table_name(),
    ];
    let row = connection
        .query_one(
            Query::select()
                .expr_as(
                    Expr::col((Alias::new("c"), Alias::new("relname"))).cast_as(Alias::new("text")),
                    Alias::new("occupied"),
                )
                .from_as(
                    (Alias::new("pg_catalog"), Alias::new("pg_namespace")),
                    Alias::new("n"),
                )
                .join_as(
                    JoinType::LeftJoin,
                    (Alias::new("pg_catalog"), Alias::new("pg_class")),
                    Alias::new("c"),
                    Condition::all()
                        .add(
                            Expr::col((Alias::new("c"), Alias::new("relnamespace")))
                                .equals((Alias::new("n"), Alias::new("oid"))),
                        )
                        // An exact ASCII case alias is occupied too. translate
                        // avoids locale-dependent lowercasing of catalog names.
                        .add(
                            Func::cust(Alias::new("pg_catalog.translate"))
                                .args([
                                    Expr::col((Alias::new("c"), Alias::new("relname")))
                                        .cast_as(Alias::new("text")),
                                    Expr::val("ABCDEFGHIJKLMNOPQRSTUVWXYZ"),
                                    Expr::val("abcdefghijklmnopqrstuvwxyz"),
                                ])
                                .is_in(names),
                        ),
                )
                .and_where(
                    Expr::col((Alias::new("n"), Alias::new("nspname")))
                        .eq(Func::cust(Alias::new("pg_catalog.current_schema"))),
                )
                .limit(1),
        )
        .await?
        // NULL/nonexistent current_schema is unknown, not an absent layout.
        .ok_or(Error::Schema)?;
    if row.try_get::<Option<String>>("", "occupied")?.is_some() {
        return Err(Error::Schema);
    }
    Ok(SchemaState::Absent)
}
