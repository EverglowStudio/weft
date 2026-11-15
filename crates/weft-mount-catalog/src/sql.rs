use crate::{CatalogError, CatalogResult, Entry, EntryKind, FileId, OccurrenceId, entities::*};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseTransaction, DbBackend, EntityTrait, QueryFilter,
    QueryResult, Set,
    sea_query::{Alias, BinOper, Expr, ExprTrait, Func, Query},
};
use serde::{Serialize, de::DeserializeOwned};
use weft_storage::items::{ItemFile, ItemSpaceKey};

pub(crate) fn uuid(value: &str) -> CatalogResult<()> {
    if uuid::Uuid::parse_str(value).is_ok_and(|id| id.to_string() == value) {
        Ok(())
    } else {
        Err(CatalogError::Invalid)
    }
}

pub(crate) fn key(key: &ItemSpaceKey) -> CatalogResult<()> {
    if [&key.app_id, &key.workspace_id]
        .into_iter()
        .all(|s| !s.is_empty() && s.len() <= 128 && !s.contains('\0'))
    {
        Ok(())
    } else {
        Err(CatalogError::Invalid)
    }
}

pub(crate) fn number(value: u64) -> CatalogResult<i64> {
    i64::try_from(value).map_err(|_| CatalogError::Capacity)
}

pub(crate) fn file(value: &ItemFile) -> CatalogResult<()> {
    if value.hash.len() != 64
        || !value
            .hash
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        || value.media_type.is_empty()
        || value.media_type.len() > 255
        || value.media_type.contains('\0')
    {
        return Err(CatalogError::Invalid);
    }
    number(value.size)?;
    Ok(())
}

pub(crate) fn encode(value: &impl Serialize) -> CatalogResult<String> {
    let value = serde_json::to_string(value).map_err(|_| CatalogError::Invalid)?;
    if value.len() > 16 * 1024 {
        return Err(CatalogError::Capacity);
    }
    Ok(value)
}

pub(crate) fn decode<T: DeserializeOwned>(value: &str) -> CatalogResult<T> {
    if value.len() > 16 * 1024 {
        return Err(CatalogError::Schema);
    }
    serde_json::from_str(value).map_err(|_| CatalogError::Schema)
}

pub(crate) async fn finish<T>(
    tx: DatabaseTransaction,
    result: CatalogResult<T>,
) -> CatalogResult<T> {
    match result {
        Ok(value) => {
            tx.commit().await?;
            Ok(value)
        }
        Err(primary) => match tx.rollback().await {
            Ok(()) => Err(primary),
            Err(rollback) => Err(CatalogError::Rollback {
                primary: Box::new(primary),
                rollback: rollback.into(),
            }),
        },
    }
}

pub(crate) async fn revision(tx: &DatabaseTransaction) -> CatalogResult<u64> {
    let changed = metadata::Entity::update_many()
        .col_expr(
            metadata::Column::Revision,
            Expr::col(metadata::Column::Revision).add(1),
        )
        .filter(metadata::Column::Id.eq(1))
        .filter(metadata::Column::SchemaVersion.eq(crate::schema::VERSION))
        .filter(metadata::Column::Revision.lt(i64::MAX))
        .exec(tx)
        .await?;
    if changed.rows_affected != 1 {
        return Err(CatalogError::Schema);
    }
    let row = metadata::Entity::find_by_id(1)
        .one(tx)
        .await?
        .ok_or(CatalogError::Schema)?;
    Ok(row.revision as u64)
}

pub(crate) async fn mount(db: &impl ConnectionTrait, id: &str) -> CatalogResult<mount::Model> {
    uuid(id)?;
    mount::Entity::find_by_id(id.to_owned())
        .one(db)
        .await?
        .ok_or(CatalogError::NotFound)
}

pub(crate) fn space(mount: &mount::Model) -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: mount.app_id.clone(),
        workspace_id: mount.workspace_id.clone(),
    }
}

pub(crate) async fn entry(
    db: &impl ConnectionTrait,
    mount: &str,
    id: OccurrenceId,
) -> CatalogResult<entry::Model> {
    entry::Entity::find_by_id((mount.to_owned(), number(id.0)?))
        .one(db)
        .await?
        .ok_or(CatalogError::NotFound)
}

pub(crate) async fn occurrence(
    db: &impl ConnectionTrait,
    mount: &str,
    parent: OccurrenceId,
    edge: &str,
) -> CatalogResult<Option<entry::Model>> {
    Ok(entry::Entity::find()
        .filter(entry::Column::MountId.eq(mount))
        .filter(entry::Column::Parent.eq(number(parent.0)?))
        .filter(entry::Column::BoundEntryId.eq(edge))
        .one(db)
        .await?)
}

pub(crate) async fn named(
    db: &impl ConnectionTrait,
    mount: &str,
    parent: OccurrenceId,
    name: &str,
) -> CatalogResult<Option<entry::Model>> {
    Ok(entry::Entity::find()
        .filter(entry::Column::MountId.eq(mount))
        .filter(entry::Column::Parent.eq(number(parent.0)?))
        .filter(entry::Column::LiveName.eq(name))
        .one(db)
        .await?)
}

pub(crate) fn snapshot(row: &entry::Model) -> CatalogResult<Entry> {
    let kind = match row.kind.as_str() {
        "directory" | crate::generation::DIRECTORY | crate::generation::frozen::DIRECTORY => {
            EntryKind::Directory
        }
        "file" | crate::generation::frozen::FILE => EntryKind::File,
        "cycle" => EntryKind::CycleLink,
        _ => return Err(CatalogError::Schema),
    };
    let file = match (&row.file_hash, row.file_size, &row.media_type) {
        (Some(hash), Some(size), Some(media_type)) if size >= 0 => Some(ItemFile {
            hash: hash.clone(),
            size: size as u64,
            media_type: media_type.clone(),
        }),
        (None, None, None) => None,
        _ => return Err(CatalogError::Schema),
    };
    // Generation directories keep a logical FileId across distinct native
    // incarnations. Ordinary directories and both link kinds keep one identity.
    let separate_incarnation =
        kind == EntryKind::File || (row.kind == "directory" && row.generation_id.is_some());
    if row.occurrence_id < 2
        || row.file_id < 2
        || row.native_incarnation < 2
        || (!separate_incarnation && row.native_incarnation != row.file_id)
        || row.parent < 2
        || row.revision < 0
        || row.content_revision.is_some_and(|revision| revision < 0)
        || (kind == EntryKind::File) != file.is_some()
        || (kind == EntryKind::File) != row.content_revision.is_some()
        || (kind == EntryKind::CycleLink) != row.link_target.is_some()
        || (crate::generation::frozen::scoped(row)
            && (row.generation_id.is_none()
                || row.native_incarnation != row.occurrence_id
                || row.bound_entry_id.as_ref() != Some(&row.canonical_item_id)))
        || (row.kind == crate::generation::DIRECTORY
            && (row.generation_id.as_ref() != Some(&row.canonical_item_id)
                || row.file_id != row.occurrence_id))
    {
        return Err(CatalogError::Schema);
    }
    Ok(Entry {
        occurrence_id: OccurrenceId(row.occurrence_id as u64),
        file_id: FileId(row.file_id as u64),
        native_incarnation: row.native_incarnation as u64,
        parent: OccurrenceId(row.parent as u64),
        entry_id: row.entry_id.clone(),
        canonical_item_id: row.canonical_item_id.clone(),
        name: row.name.clone(),
        kind,
        file,
        link_target: row.link_target.clone(),
        revision: row.revision as u64,
        content_revision: row.content_revision.map(|r| r as u64),
        present: row.live_name.is_some(),
    })
}

pub(crate) async fn saved<T: DeserializeOwned>(
    tx: &DatabaseTransaction,
    scope: &str,
    operation: &str,
    payload: &str,
) -> CatalogResult<Option<T>> {
    uuid(operation)?;
    if let Some(row) = receipt::Entity::find_by_id((scope.to_owned(), operation.to_owned()))
        .one(tx)
        .await?
    {
        if row.payload != payload {
            return Err(CatalogError::Conflict);
        }
        return decode(&row.result).map(Some);
    }
    Ok(None)
}

pub(crate) async fn save(
    tx: &DatabaseTransaction,
    scope: &str,
    operation: &str,
    payload: String,
    result: &impl Serialize,
) -> CatalogResult<()> {
    receipt::Entity::insert(receipt::ActiveModel {
        scope: Set(scope.into()),
        operation_id: Set(operation.into()),
        payload: Set(payload),
        result: Set(encode(result)?),
    })
    .exec(tx)
    .await?;
    Ok(())
}

pub(crate) fn col(table: &str, column: &str) -> Expr {
    Expr::col((Alias::new(table), Alias::new(column)))
}

/// SQL11 projection IDs are local to the platform Store; catalog facts keep UUID text.
pub(crate) fn item_space(key: &ItemSpaceKey) -> Expr {
    Expr::SubQuery(
        None,
        Box::new(
            Query::select()
                .column(Alias::new("space_id"))
                .from(Alias::new("weft_item_space_key"))
                .and_where(Expr::col(Alias::new("app_id")).eq(&key.app_id))
                .and_where(Expr::col(Alias::new("workspace_id")).eq(&key.workspace_id))
                .to_owned()
                .into(),
        ),
    )
}

pub(crate) fn item_name(space: Expr, name: &str) -> Expr {
    Expr::SubQuery(
        None,
        Box::new(
            Query::select()
                .column(Alias::new("name_id"))
                .from(Alias::new("weft_item_name"))
                .and_where(Expr::col(Alias::new("space_id")).eq(space))
                .and_where(Expr::col(Alias::new("name")).eq(name))
                .to_owned()
                .into(),
        ),
    )
}

pub(crate) fn uuid_bytes(value: &str) -> CatalogResult<Vec<u8>> {
    uuid(value)?;
    Ok(uuid::Uuid::parse_str(value)
        .map_err(|_| CatalogError::Invalid)?
        .as_bytes()
        .to_vec())
}

pub(crate) fn uuid_result(row: &QueryResult, column: &str) -> CatalogResult<String> {
    uuid::Uuid::from_slice(&row.try_get::<Vec<u8>>("", column)?)
        .map(|id| id.to_string())
        .map_err(|_| CatalogError::Schema)
}

pub(crate) fn uuid_text(backend: DbBackend, bytes: Expr) -> Expr {
    let hex: Expr = if backend == DbBackend::Postgres {
        Func::cust(Alias::new("encode"))
            .args([bytes, Expr::val("hex")])
            .into()
    } else {
        Func::lower(Func::cust(Alias::new("hex")).arg(bytes)).into()
    };
    let part = |start: i32, len: i32| -> Expr {
        Func::cust(Alias::new("substr"))
            .args([hex.clone(), start.into(), len.into()])
            .into()
    };
    [(9, 4), (13, 4), (17, 4), (21, 12)]
        .into_iter()
        .fold(part(1, 8), |text, (start, len)| {
            text.binary(BinOper::Custom("||"), "-")
                .binary(BinOper::Custom("||"), part(start, len))
        })
}
