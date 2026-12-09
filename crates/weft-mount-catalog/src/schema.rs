use crate::{CatalogError, CatalogResult, entities::*};
use sea_orm::{
    ConnectionTrait, DatabaseTransaction, EntityTrait, QuerySelect, Schema, Set,
    sea_query::{Alias, Expr, ExprTrait, Index, IndexCreateStatement, Query, SqliteQueryBuilder},
};

pub(crate) const VERSION: i32 = 13;

/// Only classify missing-table/column/type SQLite schema errors as `Schema`.
/// Transient database failures (`PoolTimeout`, `PoolClosed`, `SQLITE_BUSY`,
/// I/O errors) must surface as `CatalogError::Database`.
fn map_validate_error(error: sea_orm::DbErr) -> CatalogError {
    let is_sqlx_column_decode = matches!(
        &error,
        sea_orm::DbErr::Query(sea_orm::RuntimeErr::SqlxError(inner))
            | sea_orm::DbErr::Exec(sea_orm::RuntimeErr::SqlxError(inner))
            if matches!(
                inner.as_ref(),
                sea_orm::SqlxError::ColumnDecode { .. }
                    | sea_orm::SqlxError::ColumnNotFound(_)
                    | sea_orm::SqlxError::Decode(_)
            )
    );
    let safe = weft_storage::DatabaseError::from(error.clone());
    let is_schema_error = is_sqlx_column_decode
        || matches!(safe.category(), weft_storage::DatabaseCategory::Conversion)
        || (matches!(
            safe.category(),
            weft_storage::DatabaseCategory::Query | weft_storage::DatabaseCategory::Execution
        ) && safe.code().is_some_and(|code| {
            code.backend() == weft_storage::DatabaseBackend::Sqlite && code.value() == "1"
        }));
    if is_schema_error {
        CatalogError::Schema
    } else {
        CatalogError::from(error)
    }
}

pub(crate) async fn validate(db: &impl ConnectionTrait) -> CatalogResult<()> {
    let row = metadata::Entity::find_by_id(1)
        .one(db)
        .await
        .map_err(map_validate_error)?
        .ok_or(CatalogError::Schema)?;
    if row.schema_version != VERSION || row.revision < 0 {
        return Err(CatalogError::Schema);
    }
    if db
        .query_one(
            Query::select()
                .column(Alias::new("name"))
                .from(Alias::new("sqlite_schema"))
                .and_where(Expr::col(Alias::new("type")).eq("table"))
                .and_where(Expr::col(Alias::new("name")).eq("weft_mount_derived_node")),
        )
        .await
        .map_err(map_validate_error)?
        .is_some()
    {
        return Err(CatalogError::Schema);
    }
    mount::Entity::find()
        .limit(1)
        .all(db)
        .await
        .map_err(map_validate_error)?;
    entry::Entity::find()
        .limit(1)
        .all(db)
        .await
        .map_err(map_validate_error)?;
    object::Entity::find()
        .limit(1)
        .all(db)
        .await
        .map_err(map_validate_error)?;
    intent::Entity::find()
        .limit(1)
        .all(db)
        .await
        .map_err(map_validate_error)?;
    receipt::Entity::find()
        .limit(1)
        .all(db)
        .await
        .map_err(map_validate_error)?;
    name_binding::Entity::find()
        .limit(1)
        .all(db)
        .await
        .map_err(map_validate_error)?;
    stage::Entity::find()
        .limit(1)
        .all(db)
        .await
        .map_err(map_validate_error)?;
    native_mount::Entity::find()
        .limit(1)
        .all(db)
        .await
        .map_err(map_validate_error)?;
    attributes::Entity::find()
        .limit(1)
        .all(db)
        .await
        .map_err(map_validate_error)?;
    xattr::Entity::find()
        .limit(1)
        .all(db)
        .await
        .map_err(map_validate_error)?;
    incarnation::Entity::find()
        .limit(1)
        .all(db)
        .await
        .map_err(map_validate_error)?;
    native_entry::Entity::find()
        .limit(1)
        .all(db)
        .await
        .map_err(map_validate_error)?;
    generation::Entity::find()
        .limit(1)
        .all(db)
        .await
        .map_err(map_validate_error)?;
    generation_publication::Entity::find()
        .limit(1)
        .all(db)
        .await
        .map_err(map_validate_error)?;
    derived::Entity::find()
        .limit(1)
        .all(db)
        .await
        .map_err(map_validate_error)?;
    vfs_entry::Entity::find()
        .limit(1)
        .all(db)
        .await
        .map_err(map_validate_error)?;
    vfs_subtree::Entity::find()
        .limit(1)
        .all(db)
        .await
        .map_err(map_validate_error)?;
    vfs_slab::Entity::find()
        .limit(1)
        .all(db)
        .await
        .map_err(map_validate_error)?;
    vfs_reclaim::Entity::find()
        .limit(1)
        .all(db)
        .await
        .map_err(map_validate_error)?;
    vfs_link_override::Entity::find()
        .limit(1)
        .all(db)
        .await
        .map_err(map_validate_error)?;
    derived_identity::Entity::find()
        .limit(1)
        .all(db)
        .await
        .map_err(map_validate_error)?;
    for (name, index) in indexes() {
        let query = Query::select()
            .column(Alias::new("sql"))
            .from(Alias::new("sqlite_schema"))
            .and_where(Expr::col(Alias::new("type")).eq("index"))
            .and_where(Expr::col(Alias::new("name")).eq(name))
            .to_owned();
        let row = db
            .query_one(&query)
            .await
            .map_err(map_validate_error)?
            .ok_or(CatalogError::Schema)?;
        let actual: String = row.try_get("", "sql").map_err(|_| CatalogError::Schema)?;
        if actual != index.to_string(SqliteQueryBuilder) {
            return Err(CatalogError::Schema);
        }
    }
    Ok(())
}

/// Explicit initialization only. Existing, partial, or older layouts are never repaired.
pub(crate) async fn initialize(tx: &DatabaseTransaction) -> CatalogResult<()> {
    let tables = Query::select()
        .column(Alias::new("name"))
        .from(Alias::new("sqlite_schema"))
        .and_where(Expr::col(Alias::new("type")).eq("table"))
        .and_where(Expr::col(Alias::new("name")).like("weft_mount%"))
        .to_owned();
    if !tx.query_all(&tables).await?.is_empty() {
        return validate(tx).await;
    }
    let schema = Schema::new(tx.get_database_backend());
    for table in [
        schema.create_table_from_entity(metadata::Entity),
        schema.create_table_from_entity(mount::Entity),
        schema.create_table_from_entity(entry::Entity),
        schema.create_table_from_entity(object::Entity),
        schema.create_table_from_entity(intent::Entity),
        schema.create_table_from_entity(receipt::Entity),
        schema.create_table_from_entity(name_binding::Entity),
        schema.create_table_from_entity(stage::Entity),
        schema.create_table_from_entity(native_mount::Entity),
        schema.create_table_from_entity(attributes::Entity),
        schema.create_table_from_entity(xattr::Entity),
        schema.create_table_from_entity(incarnation::Entity),
        schema.create_table_from_entity(native_entry::Entity),
        schema.create_table_from_entity(generation::Entity),
        schema.create_table_from_entity(generation_publication::Entity),
        schema.create_table_from_entity(derived::Entity),
        schema.create_table_from_entity(vfs_entry::Entity),
        schema.create_table_from_entity(vfs_subtree::Entity),
        schema.create_table_from_entity(vfs_slab::Entity),
        schema.create_table_from_entity(vfs_reclaim::Entity),
        schema.create_table_from_entity(vfs_link_override::Entity),
        schema.create_table_from_entity(derived_identity::Entity),
    ] {
        tx.execute(&table).await?;
    }
    for (_, index) in indexes() {
        tx.execute(&index).await?;
    }
    metadata::Entity::insert(metadata::ActiveModel {
        id: Set(1),
        schema_version: Set(VERSION),
        revision: Set(0),
    })
    .exec(tx)
    .await?;
    Ok(())
}

fn indexes() -> Vec<(&'static str, IndexCreateStatement)> {
    [
        (
            "weft_mount_derived_file_id",
            "weft_mount_derived_identity",
            vec!["mount_id", "file_id"],
            true,
        ),
        (
            "weft_mount_derived_boundary",
            "weft_mount_derived",
            vec!["mount_id", "boundary_id", "phase"],
            false,
        ),
        (
            "weft_mount_derived_public",
            "weft_mount_derived",
            vec!["mount_id", "public_inode"],
            true,
        ),
        (
            "weft_mount_derived_sequence",
            "weft_mount_derived",
            vec!["mount_id", "gen_seq"],
            true,
        ),
        (
            "weft_mount_derived_ordinal",
            "weft_mount_derived",
            vec!["mount_id", "gen_ordinal"],
            true,
        ),
        (
            "weft_mount_vfs_lookup",
            "weft_mount_vfs_entry",
            vec!["mount_id", "gen", "parent_inode", "name"],
            true,
        ),
        (
            "weft_mount_vfs_readdir",
            "weft_mount_vfs_entry",
            vec![
                "mount_id",
                "gen",
                "parent_inode",
                "sort_order",
                "child_inode",
            ],
            false,
        ),
        (
            "weft_mount_vfs_gen",
            "weft_mount_vfs_entry",
            vec!["mount_id", "gen", "child_inode"],
            false,
        ),
        (
            "weft_mount_vfs_files",
            "weft_mount_vfs_entry",
            vec!["mount_id", "gen", "file_id", "child_inode"],
            false,
        ),
        (
            "weft_mount_vfs_file_id",
            "weft_mount_vfs_entry",
            vec!["mount_id", "file_id", "kind", "gen", "child_inode"],
            false,
        ),
        (
            "weft_mount_vfs_cas",
            "weft_mount_vfs_entry",
            vec!["cas_hash"],
            false,
        ),
        (
            "weft_mount_vfs_subtree_source",
            "weft_mount_vfs_subtree",
            vec!["mount_id", "source_gen", "source_parent_inode", "owner_gen"],
            false,
        ),
        (
            "weft_mount_vfs_slab_space",
            "weft_mount_vfs_slab",
            vec!["app_id", "workspace_id", "mount_id", "gen_seq"],
            false,
        ),
        (
            "weft_mount_generation_boundary",
            "weft_mount_generation",
            vec!["mount_id", "boundary_id", "generation_id"],
            false,
        ),
        (
            "weft_mount_generation_pending",
            "weft_mount_generation_publication",
            vec!["mount_id", "boundary_id", "phase"],
            false,
        ),
        (
            "weft_mount_generation_members",
            "weft_mount_entry",
            vec!["mount_id", "generation_id", "occurrence_id"],
            false,
        ),
        (
            "weft_mount_incarnation_target",
            "weft_mount_incarnation",
            vec![
                "mount_id",
                "canonical_item_id",
                "base_incarnation",
                "file_hash",
                "file_size",
                "media_type",
            ],
            false,
        ),
        (
            "weft_mount_native_identity",
            "weft_mount_native_entry",
            vec!["mount_id", "occurrence_id", "native_incarnation"],
            true,
        ),
        (
            "weft_mount_attributes_file",
            "weft_mount_attributes",
            vec!["mount_id", "file_id"],
            true,
        ),
        (
            "weft_mount_xattr_name",
            "weft_mount_xattr",
            vec!["mount_id", "file_id", "name"],
            true,
        ),
        (
            "weft_mount_inode_links",
            "weft_mount_entry",
            vec![
                "mount_id",
                "file_id",
                "native_incarnation",
                "reserved",
                "live_name",
            ],
            false,
        ),
        (
            "weft_mount_observed",
            "weft_mount_entry",
            vec!["mount_id", "observed", "kind", "occurrence_id"],
            false,
        ),
        (
            "weft_mount_stage_occurrence",
            "weft_mount_stage",
            vec!["mount_id", "active", "occurrence_id"],
            false,
        ),
        (
            "weft_mount_stage_old",
            "weft_mount_stage",
            vec!["mount_id", "active", "old_occurrence_id"],
            false,
        ),
        (
            "weft_mount_stage_target",
            "weft_mount_stage",
            vec!["mount_id", "active", "target_parent", "target_name"],
            false,
        ),
        (
            "weft_mount_stage_edge",
            "weft_mount_stage",
            vec!["mount_id", "active", "target_parent", "target_edge"],
            false,
        ),
        (
            "weft_mount_stage_source",
            "weft_mount_stage",
            vec!["mount_id", "active", "source_parent", "source_name"],
            false,
        ),
        (
            "weft_mount_stage_destination",
            "weft_mount_stage",
            vec!["mount_id", "active", "destination_occurrence_id"],
            false,
        ),
        (
            "weft_mount_occurrence",
            "weft_mount_entry",
            vec!["mount_id", "parent", "bound_entry_id"],
            true,
        ),
        (
            "weft_mount_name",
            "weft_mount_entry",
            vec!["mount_id", "parent", "live_name"],
            true,
        ),
        (
            "weft_mount_canonical",
            "weft_mount_entry",
            vec!["mount_id", "canonical_item_id", "occurrence_id"],
            false,
        ),
        (
            "weft_mount_edge",
            "weft_mount_entry",
            vec!["mount_id", "entry_id", "occurrence_id"],
            false,
        ),
        (
            "weft_mount_pending",
            "weft_mount_intent",
            vec!["mount_id", "settled", "operation_id"],
            false,
        ),
        (
            "weft_mount_superseded",
            "weft_mount_intent",
            vec!["mount_id", "superseded_by"],
            true,
        ),
        (
            "weft_mount_bound_name",
            "weft_mount_name_binding",
            vec!["mount_id", "parent_item_id", "display_name"],
            false,
        ),
        (
            "weft_mount_space",
            "weft_mount",
            vec!["app_id", "workspace_id", "mount_id"],
            false,
        ),
        (
            "weft_mount_file_id",
            "weft_mount_object",
            vec!["mount_id", "file_id"],
            true,
        ),
    ]
    .into_iter()
    .chain(
        weft_storage::items::MOUNT_EDGE_INDEXES
            .iter()
            .map(|&(name, columns)| (name, "weft_item_edge", columns.to_vec(), false)),
    )
    .map(|(name, table, columns, unique)| {
        let mut index = Index::create();
        index.name(name).table(Alias::new(table));
        for column in columns {
            index.col(Alias::new(column));
        }
        if unique {
            index.unique();
        }
        (name, index)
    })
    .collect()
}
