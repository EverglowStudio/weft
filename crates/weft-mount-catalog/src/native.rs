use crate::{
    AttributeSnapshot, AttributeUpdate, Attributes, CatalogError, CatalogResult, CatalogStore,
    Entry, EntryKind, MAX_XATTR_NAMES, MAX_XATTR_TOTAL_BYTES, OccurrenceId,
    SUPPORTED_ATTRIBUTE_FLAGS,
    entities::{attributes, entry, metadata, native_mount},
    sql,
};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseTransaction, EntityTrait, FromQueryResult, IdenStatic,
    IntoActiveModel, Iterable, QueryFilter, QuerySelect, Set,
    sea_query::{Alias, Asterisk, Expr, ExprTrait, OnConflict, Query},
};
use std::time::{SystemTime, UNIX_EPOCH};

mod create;
mod lookup;
mod page;
mod xattrs;

pub(crate) fn now_ns() -> CatalogResult<i64> {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(value) => i64::try_from(value.as_nanos()).map_err(|_| CatalogError::Capacity),
        Err(error) => i64::try_from(error.duration().as_nanos())
            .ok()
            .and_then(i64::checked_neg)
            .ok_or(CatalogError::Capacity),
    }
}

pub(crate) async fn config(
    tx: &DatabaseTransaction,
    mount: &str,
) -> CatalogResult<native_mount::Model> {
    let value = native_mount::Entity::find_by_id(mount.to_owned())
        .one(tx)
        .await?
        .ok_or(CatalogError::Invalid)?;
    config_row(value)
}

pub(crate) fn config_row(value: native_mount::Model) -> CatalogResult<native_mount::Model> {
    if !(0..i64::from(u32::MAX)).contains(&value.uid)
        || !(0..i64::from(u32::MAX)).contains(&value.gid)
    {
        return Err(CatalogError::Schema);
    }
    Ok(value)
}

async fn fixed_entry(
    tx: &DatabaseTransaction,
    mount: &str,
    id: OccurrenceId,
) -> CatalogResult<Entry> {
    sql::uuid(mount)?;
    crate::derived::read::get(tx, mount, id).await
}

pub(crate) fn initial(owner: &native_mount::Model, value: &Entry, at: i64) -> attributes::Model {
    attributes::Model {
        mount_id: owner.mount_id.clone(),
        file_id: value.file_id.0 as i64,
        mode: match value.kind {
            EntryKind::Directory => 0o755,
            EntryKind::File => 0o644,
            EntryKind::CycleLink | EntryKind::GenerationLink => 0o777,
        },
        flags: 0,
        access_time_ns: at,
        modify_time_ns: at,
        change_time_ns: at,
        birth_time_ns: at,
        added_time_ns: at,
        backup_time_ns: 0,
        xattr_count: 0,
        xattr_bytes: 0,
    }
}

async fn load(
    tx: &DatabaseTransaction,
    owner: &native_mount::Model,
    value: &Entry,
) -> CatalogResult<attributes::Model> {
    let row =
        attributes::Entity::find_by_id((owner.mount_id.clone(), sql::number(value.file_id.0)?))
            .one(tx)
            .await?;
    attribute_row(owner, value, row)
}

fn attribute_row(
    owner: &native_mount::Model,
    value: &Entry,
    row: Option<attributes::Model>,
) -> CatalogResult<attributes::Model> {
    // Existing graph projections have stable mount defaults until their
    // first explicit metadata mutation. Reads never create or repair rows.
    let row = row.unwrap_or_else(|| initial(owner, value, owner.initialized_ns));
    if !(0..=0o7777).contains(&row.mode)
        || row.flags < 0
        || row.flags > i64::from(u32::MAX)
        || row.flags as u32 & !SUPPORTED_ATTRIBUTE_FLAGS != 0
        || !(0..=MAX_XATTR_NAMES as i32).contains(&row.xattr_count)
        || !(0..=MAX_XATTR_TOTAL_BYTES as i64).contains(&row.xattr_bytes)
    {
        return Err(CatalogError::Schema);
    }
    Ok(row)
}

fn validate_update(owner: &native_mount::Model, update: &AttributeUpdate) -> CatalogResult<()> {
    if update.uid.is_some_and(|v| i64::from(v) != owner.uid)
        || update.gid.is_some_and(|v| i64::from(v) != owner.gid)
    {
        return Err(CatalogError::PermissionDenied);
    }
    if update.mode.is_some_and(|v| v & !0o7777 != 0) {
        return Err(CatalogError::Invalid);
    }
    if update
        .flags
        .is_some_and(|v| v & !SUPPORTED_ATTRIBUTE_FLAGS != 0)
    {
        return Err(CatalogError::Unsupported);
    }
    Ok(())
}

fn apply_update(row: &mut attributes::Model, update: &AttributeUpdate, at: i64) {
    if let Some(value) = update.mode {
        row.mode = value as i32;
    }
    if let Some(value) = update.flags {
        row.flags = i64::from(value);
    }
    if let Some(value) = update.access_time_ns {
        row.access_time_ns = value;
    }
    if let Some(value) = update.modify_time_ns {
        row.modify_time_ns = value;
    }
    if let Some(value) = update.birth_time_ns {
        row.birth_time_ns = value;
    }
    if let Some(value) = update.added_time_ns {
        row.added_time_ns = value;
    }
    if let Some(value) = update.backup_time_ns {
        row.backup_time_ns = value;
    }
    row.change_time_ns = at;
}

async fn save(tx: &DatabaseTransaction, row: attributes::Model) -> CatalogResult<()> {
    attributes::Entity::insert(row.into_active_model())
        .on_conflict(
            OnConflict::columns([attributes::Column::MountId, attributes::Column::FileId])
                .update_columns([
                    attributes::Column::Mode,
                    attributes::Column::Flags,
                    attributes::Column::AccessTimeNs,
                    attributes::Column::ModifyTimeNs,
                    attributes::Column::ChangeTimeNs,
                    attributes::Column::BirthTimeNs,
                    attributes::Column::AddedTimeNs,
                    attributes::Column::BackupTimeNs,
                    attributes::Column::XattrCount,
                    attributes::Column::XattrBytes,
                ])
                .to_owned(),
        )
        .exec(tx)
        .await?;
    Ok(())
}

async fn snapshot(
    tx: &DatabaseTransaction,
    mount: &str,
    id: OccurrenceId,
) -> CatalogResult<AttributeSnapshot> {
    if let Some(snapshot) = crate::derived::read::probe::native(tx, mount, id, None).await? {
        return Ok(snapshot);
    }
    let row = sql::entry(tx, mount, id).await?;
    if row.reserved {
        return Err(CatalogError::NotFound);
    }
    let generation = sql::snapshot(&row)?.native_incarnation;
    crate::incarnation::snapshot_from_row(tx, mount, id, generation, Some(&row)).await
}

pub(crate) async fn raw_snapshot(
    tx: &DatabaseTransaction,
    mount: &str,
    value: Entry,
    parent_file_id: crate::FileId,
) -> CatalogResult<AttributeSnapshot> {
    // Bind out-of-range IDs as NULL, then report Capacity at the original
    // validation points below instead of preceding the owner/attribute errors.
    let file_id = i64::try_from(value.file_id.0).ok();
    let incarnation = i64::try_from(value.native_incarnation).ok();
    let links = Query::select()
        .expr(Expr::col(Asterisk).count())
        .from(entry::Entity)
        .and_where(entry::Column::MountId.eq(mount))
        .and_where(entry::Column::FileId.eq(file_id))
        .and_where(entry::Column::NativeIncarnation.eq(incarnation))
        .and_where(entry::Column::Reserved.eq(false))
        .and_where(entry::Column::LiveName.is_not_null())
        .to_owned();
    let mut query = Query::select();
    for column in native_mount::Column::iter() {
        query.expr_as(
            Expr::col(column.as_column_ref()),
            Alias::new(format!("owner_{}", column.as_str())),
        );
    }
    for column in attributes::Column::iter() {
        query.expr_as(
            Expr::col(column.as_column_ref()),
            Alias::new(format!("attrs_{}", column.as_str())),
        );
    }
    for column in metadata::Column::iter() {
        query.expr_as(
            Expr::col(column.as_column_ref()),
            Alias::new(format!("revision_{}", column.as_str())),
        );
    }
    query
        .expr_as(links, Alias::new("link_count"))
        .from(native_mount::Entity)
        .left_join(
            attributes::Entity,
            Expr::col(attributes::Column::MountId.as_column_ref())
                .eq(Expr::col(native_mount::Column::MountId.as_column_ref()))
                .and(attributes::Column::FileId.eq(file_id)),
        )
        .left_join(metadata::Entity, metadata::Column::Id.eq(1))
        .and_where(native_mount::Column::MountId.eq(mount));
    let result = tx.query_one(&query).await?;
    let result = result.ok_or(CatalogError::Invalid)?;
    let owner = config_row(native_mount::Model::from_query_result(&result, "owner_")?)?;
    sql::number(value.file_id.0)?;
    // Only an absent joined primary key means defaults. Decode an existing
    // row strictly so malformed fields cannot be mistaken for missing attrs.
    let row = if result
        .try_get::<Option<i64>>("", "attrs_file_id")?
        .is_some()
    {
        Some(attributes::Model::from_query_result(&result, "attrs_")?)
    } else {
        None
    };
    let row = attribute_row(&owner, &value, row)?;
    sql::number(value.native_incarnation)?;
    let link_count = result.try_get::<i64>("", "link_count")? as u64;
    if result.try_get::<Option<i32>>("", "revision_id")?.is_none() {
        return Err(CatalogError::Schema);
    }
    let revision = revision_row(metadata::Model::from_query_result(&result, "revision_")?)?;
    Ok(assemble(
        value,
        parent_file_id,
        &owner,
        row,
        link_count,
        revision,
    ))
}

async fn snapshot_revision(tx: &DatabaseTransaction) -> CatalogResult<u64> {
    let revision = metadata::Entity::find_by_id(1)
        .one(tx)
        .await?
        .ok_or(CatalogError::Schema)?;
    revision_row(revision)
}

fn revision_row(revision: metadata::Model) -> CatalogResult<u64> {
    if revision.schema_version != crate::schema::VERSION || revision.revision < 0 {
        return Err(CatalogError::Schema);
    }
    Ok(revision.revision as u64)
}

pub(crate) fn assemble(
    value: Entry,
    parent_file_id: crate::FileId,
    owner: &native_mount::Model,
    row: attributes::Model,
    link_count: u64,
    revision: u64,
) -> AttributeSnapshot {
    AttributeSnapshot {
        entry: value,
        parent_file_id,
        attributes: Attributes {
            mode: row.mode as u32,
            uid: owner.uid as u32,
            gid: owner.gid as u32,
            flags: row.flags as u32,
            link_count,
            access_time_ns: row.access_time_ns,
            modify_time_ns: row.modify_time_ns,
            change_time_ns: row.change_time_ns,
            birth_time_ns: row.birth_time_ns,
            added_time_ns: row.added_time_ns,
            backup_time_ns: row.backup_time_ns,
        },
        revision,
    }
}

/// Called only for a newly allocated inode, never to reset an alias's metadata.
pub(crate) async fn allocated(
    tx: &DatabaseTransaction,
    mount: &str,
    value: &Entry,
) -> CatalogResult<()> {
    let Some(owner) = native_mount::Entity::find_by_id(mount.to_owned())
        .one(tx)
        .await?
    else {
        return Ok(());
    };
    if attributes::Entity::find_by_id((mount.to_owned(), sql::number(value.file_id.0)?))
        .one(tx)
        .await?
        .is_none()
    {
        save(tx, initial(&owner, value, now_ns()?)).await?;
    }
    Ok(())
}

/// Ordinary namespace mutation; old metadata is retained after unlink.
pub(crate) async fn namespace_changed(
    tx: &DatabaseTransaction,
    mount: &str,
    value: &Entry,
    parents: &[OccurrenceId],
) -> CatalogResult<()> {
    if native_mount::Entity::find_by_id(mount.to_owned())
        .one(tx)
        .await?
        .is_none()
    {
        return Ok(());
    }
    let owner = config(tx, mount).await?;
    let at = now_ns()?;
    let mut row = load(tx, &owner, value).await?;
    row.change_time_ns = at;
    save(tx, row).await?;
    let mut parents = parents.to_vec();
    parents.sort_unstable();
    parents.dedup();
    for id in parents {
        let parent = fixed_entry(tx, mount, id).await?;
        let mut row = load(tx, &owner, &parent).await?;
        row.modify_time_ns = at;
        row.change_time_ns = at;
        save(tx, row).await?;
    }
    sql::revision(tx).await?;
    Ok(())
}

impl CatalogStore {
    /// Explicit, persistent mount ownership. Reopen with the same owner is
    /// idempotent; an ordinary attributes read never initializes this fact.
    pub async fn configure_attributes(&self, mount: &str, uid: u32, gid: u32) -> CatalogResult<()> {
        if uid == u32::MAX || gid == u32::MAX {
            return Err(CatalogError::Invalid);
        }
        let tx = self.begin().await?;
        let result = async {
            sql::mount(&tx, mount).await?;
            if let Some(old) = native_mount::Entity::find_by_id(mount.to_owned())
                .one(&tx)
                .await?
            {
                return if old.uid == i64::from(uid) && old.gid == i64::from(gid) {
                    Ok(())
                } else {
                    Err(CatalogError::Conflict)
                };
            }
            native_mount::Entity::insert(native_mount::ActiveModel {
                mount_id: Set(mount.to_owned()),
                uid: Set(i64::from(uid)),
                gid: Set(i64::from(gid)),
                initialized_ns: Set(now_ns()?),
            })
            .exec(&tx)
            .await?;
            sql::revision(&tx).await?;
            let projected: Vec<i64> = crate::entities::derived::Entity::find()
                .select_only()
                .column(crate::entities::derived::Column::PublicInode)
                .filter(crate::entities::derived::Column::MountId.eq(mount))
                .filter(crate::entities::derived::Column::PublicInode.is_not_null())
                .into_tuple()
                .all(&tx)
                .await?;
            for id in projected {
                crate::derived::read::project_public_anchor(&tx, mount, OccurrenceId(id as u64))
                    .await?;
            }
            Ok(())
        }
        .await;
        sql::finish(tx, result).await
    }

    /// Includes retained tombstones and their original parent identity. No
    /// lookup, lazy realization, repair, or inode redirection occurs here.
    pub async fn attributes(
        &self,
        mount: &str,
        occurrence: OccurrenceId,
    ) -> CatalogResult<AttributeSnapshot> {
        if let Some(snapshot) = self.live_attributes(mount, occurrence, None).await? {
            return Ok(snapshot);
        }
        if let Some(snapshot) =
            crate::derived::read::probe::native(self.read_connection()?, mount, occurrence, None)
                .await?
        {
            return Ok(snapshot);
        }
        let tx = self.attribute_read_snapshot().await?;
        let result = snapshot(&tx, mount, occurrence).await;
        sql::finish(tx, result).await
    }

    pub async fn set_attributes(
        &self,
        request: &crate::SetAttributes,
    ) -> CatalogResult<AttributeSnapshot> {
        sql::uuid(&request.operation_id)?;
        sql::uuid(&request.mount_id)?;
        let scope = sql::encode(&("mount", &request.mount_id))?;
        let payload = sql::encode(&("attributes", request))?;
        let tx = self.begin().await?;
        let result = async {
            let value = crate::incarnation::validate(
                &tx,
                &request.mount_id,
                request.occurrence_id,
                request.native_incarnation,
            )
            .await?
            .entry;
            crate::generation::writable_native(&tx, &request.mount_id, &value).await?;
            if let Some(saved) = sql::saved(&tx, &scope, &request.operation_id, &payload).await? {
                return Ok(saved);
            }
            let owner = config(&tx, &request.mount_id).await?;
            validate_update(&owner, &request.update)?;
            let mut row = load(&tx, &owner, &value).await?;
            apply_update(&mut row, &request.update, now_ns()?);
            save(&tx, row).await?;
            sql::revision(&tx).await?;
            let result = crate::incarnation::snapshot(
                &tx,
                &request.mount_id,
                request.occurrence_id,
                request.native_incarnation,
            )
            .await?;
            sql::save(&tx, &scope, &request.operation_id, payload, &result).await?;
            Ok(result)
        }
        .await;
        sql::finish(tx, result).await
    }

    /// Persist the mtime of a successful host byte mutation. The operation's
    /// stable identity, not a caller-generated timestamp, owns replay. This
    /// separate receipt scope can reuse the `weft-writeback` byte operation's UUID.
    pub async fn touch_file(
        &self,
        mount: &str,
        occurrence: OccurrenceId,
        operation_id: &str,
    ) -> CatalogResult<AttributeSnapshot> {
        sql::uuid(mount)?;
        sql::uuid(operation_id)?;
        let scope = sql::encode(&("touch-file", mount))?;
        let payload = sql::encode(&(mount, occurrence))?;
        let tx = self.begin().await?;
        let result = async {
            crate::generation::writable(&sql::entry(&tx, mount, occurrence).await?)?;
            if let Some(saved) = sql::saved(&tx, &scope, operation_id, &payload).await? {
                return Ok(saved);
            }
            let value = fixed_entry(&tx, mount, occurrence).await?;
            if value.kind != EntryKind::File {
                return Err(CatalogError::NotFile);
            }
            let owner = config(&tx, mount).await?;
            let mut row = load(&tx, &owner, &value).await?;
            let at = now_ns()?;
            apply_update(
                &mut row,
                &AttributeUpdate {
                    modify_time_ns: Some(at),
                    ..Default::default()
                },
                at,
            );
            save(&tx, row).await?;
            sql::revision(&tx).await?;
            let result = snapshot(&tx, mount, occurrence).await?;
            sql::save(&tx, &scope, operation_id, payload, &result).await?;
            Ok(result)
        }
        .await;
        sql::finish(tx, result).await
    }
    /// Exact retained native identity; never retargets an old generation.
    pub async fn attributes_native(
        &self,
        mount: &str,
        occurrence: OccurrenceId,
        native_incarnation: u64,
    ) -> CatalogResult<AttributeSnapshot> {
        if let Some(snapshot) = self
            .live_attributes(mount, occurrence, Some(native_incarnation))
            .await?
        {
            return Ok(snapshot);
        }
        if let Some(snapshot) = crate::derived::read::probe::native(
            self.read_connection()?,
            mount,
            occurrence,
            Some(native_incarnation),
        )
        .await?
        {
            return Ok(snapshot);
        }
        let tx = self.attribute_read_snapshot().await?;
        let result = crate::incarnation::snapshot(&tx, mount, occurrence, native_incarnation).await;
        sql::finish(tx, result).await
    }

    /// The generation must be canonical current, even if this occurrence is an
    /// installed temporary tombstone or an alias awaiting its own replacement.
    pub async fn validate_native(
        &self,
        mount: &str,
        occurrence: OccurrenceId,
        native_incarnation: u64,
    ) -> CatalogResult<AttributeSnapshot> {
        let tx = self.begin().await?;
        let result = async {
            let value =
                crate::incarnation::validate(&tx, mount, occurrence, native_incarnation).await?;
            crate::generation::writable_native(&tx, mount, &value.entry).await?;
            Ok(value)
        }
        .await;
        sql::finish(tx, result).await
    }

    /// Stable host byte-operation UUID plus expected native generation. The
    /// fence, first real timestamp and saved receipt share one transaction.
    pub async fn touch_file_native(
        &self,
        mount: &str,
        occurrence: OccurrenceId,
        native_incarnation: u64,
        operation_id: &str,
    ) -> CatalogResult<AttributeSnapshot> {
        sql::uuid(mount)?;
        sql::uuid(operation_id)?;
        let scope = sql::encode(&("touch-file-native", mount))?;
        let payload = sql::encode(&(mount, occurrence, native_incarnation))?;
        let tx = self.begin().await?;
        let result = async {
            let value = crate::incarnation::validate(&tx, mount, occurrence, native_incarnation)
                .await?
                .entry;
            crate::generation::writable_native(&tx, mount, &value).await?;
            if let Some(saved) = sql::saved(&tx, &scope, operation_id, &payload).await? {
                return Ok(saved);
            }
            if value.kind != EntryKind::File {
                return Err(CatalogError::NotFile);
            }
            let owner = config(&tx, mount).await?;
            let mut row = load(&tx, &owner, &value).await?;
            let at = now_ns()?;
            apply_update(
                &mut row,
                &AttributeUpdate {
                    modify_time_ns: Some(at),
                    ..Default::default()
                },
                at,
            );
            save(&tx, row).await?;
            sql::revision(&tx).await?;
            let result =
                crate::incarnation::snapshot(&tx, mount, occurrence, native_incarnation).await?;
            sql::save(&tx, &scope, operation_id, payload, &result).await?;
            Ok(result)
        }
        .await;
        sql::finish(tx, result).await
    }
}
