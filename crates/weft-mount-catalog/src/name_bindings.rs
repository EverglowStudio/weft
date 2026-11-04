use crate::{
    CatalogResult,
    entities::{mount, name_binding},
    graph::{self, GraphEntry},
    sql,
};
use sea_orm::{
    ConnectionTrait, DatabaseTransaction, DbBackend, EntityTrait, Set,
    sea_query::{Alias, Cond, Expr, ExprTrait, JoinType, SelectStatement},
};

/// A local replacement binds the selected displayed path to the surviving edge.
/// Raw name and parent are part of the binding; later graph renames/moves do not
/// silently carry an obsolete path reservation into a different namespace.
pub(crate) async fn name(
    db: &impl ConnectionTrait,
    mount: &mount::Model,
    edge: &GraphEntry,
) -> CatalogResult<Option<String>> {
    Ok(
        name_binding::Entity::find_by_id((mount.mount_id.clone(), edge.edge_id.clone()))
            .one(db)
            .await?
            .filter(|row| row.parent_item_id == edge.parent_id && row.graph_name == edge.name)
            .map(|row| row.display_name),
    )
}

pub(crate) fn at(
    backend: DbBackend,
    mount: &mount::Model,
    parent: &str,
    name: &str,
) -> CatalogResult<SelectStatement> {
    let mut query = graph::edges(&sql::space(mount), parent)?;
    query
        .join_as(
            JoinType::InnerJoin,
            name_binding::Entity,
            Alias::new("b"),
            Cond::all()
                .add(
                    sql::col("b", "entry_id").eq(sql::uuid_text(backend, sql::col("e", "edge_id"))),
                )
                .add(
                    sql::col("b", "parent_item_id")
                        .eq(sql::uuid_text(backend, sql::col("e", "parent_id"))),
                )
                .add(sql::col("b", "graph_name").eq(sql::col("e", "name"))),
        )
        .and_where(sql::col("b", "mount_id").eq(&mount.mount_id))
        .and_where(sql::col("b", "parent_item_id").eq(parent))
        .and_where(sql::col("b", "display_name").eq(name));
    Ok(query)
}

pub(crate) async fn reserved(
    db: &impl ConnectionTrait,
    mount: &mount::Model,
    edge: &GraphEntry,
    name: &str,
) -> CatalogResult<bool> {
    let mut query = at(db.get_database_backend(), mount, &edge.parent_id, name)?;
    query
        .expr(Expr::val(1))
        .and_where(sql::col("e", "edge_id").ne(sql::uuid_bytes(&edge.edge_id)?))
        .limit(1);
    Ok(db.query_one(&query).await?.is_some())
}

pub(crate) async fn clear(tx: &DatabaseTransaction, mount: &str, edge: &str) -> CatalogResult<()> {
    name_binding::Entity::delete_by_id((mount.to_owned(), edge.to_owned()))
        .exec(tx)
        .await?;
    Ok(())
}

pub(crate) async fn bind(
    tx: &DatabaseTransaction,
    mount: &str,
    edge: &GraphEntry,
    name: &str,
) -> CatalogResult<()> {
    name_binding::Entity::insert(name_binding::ActiveModel {
        mount_id: Set(mount.into()),
        entry_id: Set(edge.edge_id.clone()),
        parent_item_id: Set(edge.parent_id.clone()),
        graph_name: Set(edge.name.clone()),
        display_name: Set(name.into()),
    })
    .exec(tx)
    .await?;
    Ok(())
}
