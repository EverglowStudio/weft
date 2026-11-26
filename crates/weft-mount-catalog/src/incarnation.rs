//! Native content generations. Namespace rows are per alias; object is the
//! writable current generation. Retained history never redirects an identity.
use crate::{
    AttributeSnapshot, Attributes, CatalogError, CatalogResult, Entry, EntryKind, FileId,
    OccurrenceId,
    entities::{entry, incarnation, native_entry, native_mount, object},
    sql,
};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, DatabaseTransaction, EntityTrait, IntoActiveModel, QueryFilter,
    Set, sea_query::OnConflict,
};
use serde::{Deserialize, Serialize};
use weft_storage::items::ItemFile;

#[path = "native/public_parents.rs"]
pub(crate) mod public_parents;

#[derive(Serialize, Deserialize)]
struct Frozen {
    file: ItemFile,
    content_revision: u64,
    attributes: Option<Attributes>,
}

pub(crate) fn file(value: &object::Model) -> ItemFile {
    ItemFile {
        hash: value.file_hash.clone(),
        size: value.file_size as u64,
        media_type: value.media_type.clone(),
    }
}

pub(crate) async fn object(
    tx: &DatabaseTransaction,
    mount: &str,
    canonical: &str,
) -> CatalogResult<object::Model> {
    object::Entity::find_by_id((mount.to_owned(), canonical.to_owned()))
        .one(tx)
        .await?
        .ok_or(CatalogError::Schema)
}

async fn local_attributes(
    tx: &DatabaseTransaction,
    mount: &str,
    value: &Entry,
) -> CatalogResult<Option<Attributes>> {
    if native_mount::Entity::find_by_id(mount.to_owned())
        .one(tx)
        .await?
        .is_none()
    {
        return Ok(None);
    }
    let mut value = value.clone();
    let parent = public_parents::project(tx, mount, &mut value).await?;
    Ok(Some(
        crate::native::raw_snapshot(tx, mount, value, parent)
            .await?
            .attributes,
    ))
}

/// Each temporary consumes a fresh occurrence budget slot. Aliases of one
/// target version reuse its generation, never another generation's FSItem.
pub(crate) async fn reserve(
    tx: &DatabaseTransaction,
    mount: &str,
    source: &Entry,
    desired: &crate::DesiredEntry,
    name: &str,
) -> CatalogResult<Entry> {
    let target = desired.file.as_ref().ok_or(CatalogError::NotFile)?;
    let current = object(tx, mount, &source.canonical_item_id).await?;
    let id = crate::catalog::allocate(tx, mount).await?;
    let revision = sql::revision(tx).await?;
    let (generation, content_revision) = if file(&current) == *target {
        (current.native_incarnation, current.revision)
    } else if let Some(candidate) = incarnation::Entity::find()
        .filter(incarnation::Column::MountId.eq(mount))
        .filter(incarnation::Column::CanonicalItemId.eq(&source.canonical_item_id))
        .filter(incarnation::Column::BaseIncarnation.eq(current.native_incarnation))
        .filter(incarnation::Column::FileHash.eq(&target.hash))
        .filter(incarnation::Column::FileSize.eq(sql::number(target.size)?))
        .filter(incarnation::Column::MediaType.eq(&target.media_type))
        .one(tx)
        .await?
    {
        (candidate.native_incarnation, candidate.revision)
    } else {
        let initial = local_attributes(tx, mount, source)
            .await?
            .map(|a| sql::encode(&a))
            .transpose()?;
        incarnation::Entity::insert(incarnation::ActiveModel {
            mount_id: Set(mount.into()),
            native_incarnation: Set(sql::number(id.0)?),
            canonical_item_id: Set(source.canonical_item_id.clone()),
            file_id: Set(sql::number(source.file_id.0)?),
            base_incarnation: Set(current.native_incarnation),
            file_hash: Set(target.hash.clone()),
            file_size: Set(sql::number(target.size)?),
            media_type: Set(target.media_type.clone()),
            revision: Set(sql::number(revision)?),
            initial_attributes: Set(initial),
            frozen: Set(None),
        })
        .exec(tx)
        .await?;
        (sql::number(id.0)?, sql::number(revision)?)
    };
    if generation == sql::number(source.native_incarnation)? {
        return Err(CatalogError::Conflict);
    }
    let mut row = sql::entry(tx, mount, source.occurrence_id).await?;
    row.occurrence_id = sql::number(id.0)?;
    row.native_incarnation = generation;
    row.bound_entry_id = None;
    row.parent = sql::number(desired.parent.0)?;
    row.name = name.into();
    row.live_name = None;
    row.file_hash = Some(target.hash.clone());
    row.file_size = Some(sql::number(target.size)?);
    row.media_type = Some(target.media_type.clone());
    row.revision = sql::number(revision)?;
    row.content_revision = Some(content_revision);
    row.reserved = true;
    row.observed = false;
    let value = sql::snapshot(&row)?;
    entry::Entity::insert(row.into_active_model())
        .exec(tx)
        .await?;
    Ok(value)
}

/// Freeze at the actual first cutover, after accepted in-place work drained.
/// Later alias callbacks must not overwrite this generation's historical data.
pub(crate) async fn install(
    tx: &DatabaseTransaction,
    mount: &str,
    source: &Entry,
    temporary: &Entry,
) -> CatalogResult<()> {
    let current = object(tx, mount, &source.canonical_item_id).await?;
    let target = temporary.file.as_ref().ok_or(CatalogError::Schema)?;
    if current.native_incarnation == sql::number(temporary.native_incarnation)? {
        return if file(&current) == *target {
            Ok(())
        } else {
            Err(CatalogError::Conflict)
        };
    }
    let next = incarnation::Entity::find_by_id((
        mount.to_owned(),
        sql::number(temporary.native_incarnation)?,
    ))
    .one(tx)
    .await?
    .ok_or(CatalogError::Schema)?;
    if next.base_incarnation != current.native_incarnation
        || next.frozen.is_some()
        || current.native_incarnation != sql::number(source.native_incarnation)?
        || file(&current) != *source.file.as_ref().ok_or(CatalogError::Schema)?
    {
        return Err(CatalogError::Conflict);
    }
    let frozen = Frozen {
        file: file(&current),
        content_revision: current.revision as u64,
        attributes: local_attributes(tx, mount, source).await?,
    };
    incarnation::Entity::insert(incarnation::ActiveModel {
        mount_id: Set(mount.into()),
        native_incarnation: Set(current.native_incarnation),
        canonical_item_id: Set(current.canonical_item_id.clone()),
        file_id: Set(current.file_id),
        base_incarnation: Set(current.native_incarnation),
        file_hash: Set(current.file_hash.clone()),
        file_size: Set(current.file_size),
        media_type: Set(current.media_type.clone()),
        revision: Set(current.revision),
        initial_attributes: Set(None),
        frozen: Set(Some(sql::encode(&frozen)?)),
    })
    .on_conflict(
        OnConflict::columns([
            incarnation::Column::MountId,
            incarnation::Column::NativeIncarnation,
        ])
        .update_column(incarnation::Column::Frozen)
        .to_owned(),
    )
    .exec(tx)
    .await?;
    let mut updated = current.into_active_model();
    updated.native_incarnation = Set(sql::number(temporary.native_incarnation)?);
    updated.file_hash = Set(target.hash.clone());
    updated.file_size = Set(sql::number(target.size)?);
    updated.media_type = Set(target.media_type.clone());
    updated.revision = Set(sql::number(
        temporary.content_revision.ok_or(CatalogError::Schema)?,
    )?);
    updated.update(tx).await?;
    Ok(())
}

/// Preserve the exact retired identity before reusing an alias's namespace row
/// or removing a consumed temporary row. Capacity and identifiers stay spent.
pub(crate) async fn retire(
    tx: &DatabaseTransaction,
    mount: &str,
    value: &Entry,
) -> CatalogResult<()> {
    let mut retired = value.clone();
    retired.present = false;
    let parent = public_parents::project(tx, mount, &mut retired).await?;
    native_entry::Entity::insert(native_entry::ActiveModel {
        mount_id: Set(mount.into()),
        occurrence_id: Set(sql::number(value.occurrence_id.0)?),
        native_incarnation: Set(sql::number(value.native_incarnation)?),
        parent_file_id: Set(sql::number(parent.0)?),
        entry: Set(sql::encode(&retired)?),
    })
    .on_conflict(
        OnConflict::columns([
            native_entry::Column::MountId,
            native_entry::Column::OccurrenceId,
            native_entry::Column::NativeIncarnation,
        ])
        .update_columns([
            native_entry::Column::ParentFileId,
            native_entry::Column::Entry,
        ])
        .to_owned(),
    )
    .exec(tx)
    .await?;
    Ok(())
}

pub(crate) async fn discard_temporary(
    tx: &DatabaseTransaction,
    mount: &str,
    temporary: &Entry,
    materialized: bool,
) -> CatalogResult<()> {
    if materialized {
        retire(tx, mount, temporary).await?;
    }
    entry::Entity::delete_by_id((mount.to_owned(), sql::number(temporary.occurrence_id.0)?))
        .exec(tx)
        .await?;
    Ok(())
}

// Both kinds of readonly inode carry immutable bytes/revision in their own
// occurrence. Neither should be redirected to a later writable incarnation.
pub(crate) fn readonly_projection(row: &entry::Model) -> bool {
    (row.generation_id.is_some() && row.bound_entry_id.is_none())
        || crate::generation::frozen::scoped(row)
}

/// A derived file keeps its own revision and initial attributes, but its
/// live link count still comes from this transaction's namespace.
pub(crate) fn apply_derived_version(
    snapshot: &mut AttributeSnapshot,
    version: &incarnation::Model,
) -> CatalogResult<()> {
    if version.file_id != sql::number(snapshot.entry.file_id.0)?
        || version.canonical_item_id != snapshot.entry.canonical_item_id
    {
        return Err(CatalogError::Schema);
    }
    if let Some(encoded) = &version.initial_attributes {
        let mut attributes: Attributes = sql::decode(encoded)?;
        attributes.link_count = snapshot.attributes.link_count;
        snapshot.attributes = attributes;
    }
    snapshot.entry.content_revision = Some(version.revision as u64);
    Ok(())
}

/// No latest-identity fallback: locate this exact current row or actual native
/// tombstone, then resolve bytes/metadata only inside its own generation.
pub(crate) async fn snapshot(
    tx: &DatabaseTransaction,
    mount: &str,
    occurrence: OccurrenceId,
    generation: u64,
) -> CatalogResult<AttributeSnapshot> {
    sql::uuid(mount)?;
    if generation < 2 {
        return Err(CatalogError::Invalid);
    }
    sql::number(generation)?;
    if let Some(row) = crate::derived::read::inode(tx, mount, occurrence).await? {
        return crate::derived::read::native_attributes(tx, mount, &row, generation).await;
    }
    if let Some(anchor) = crate::derived::read::public_snapshot(tx, mount, occurrence).await? {
        return crate::derived::read::exact_anchor(&anchor, generation);
    }
    let current_row = entry::Entity::find_by_id((mount.to_owned(), sql::number(occurrence.0)?))
        .one(tx)
        .await?;
    snapshot_from_row(tx, mount, occurrence, generation, current_row.as_ref()).await
}

/// Reuse this mount/occurrence lookup from the same transaction, including a
/// proven miss. The caller has validated the mount and must not mutate the entry
/// between that lookup and this read.
pub(crate) async fn snapshot_from_row(
    tx: &DatabaseTransaction,
    mount: &str,
    occurrence: OccurrenceId,
    generation: u64,
    current_row: Option<&entry::Model>,
) -> CatalogResult<AttributeSnapshot> {
    if generation < 2 {
        return Err(CatalogError::Invalid);
    }
    let generation_sql = sql::number(generation)?;
    sql::number(occurrence.0)?;
    let (mut value, parent) = if let Some(row) =
        current_row.filter(|r| !r.reserved && r.native_incarnation == generation_sql)
    {
        let mut value = sql::snapshot(row)?;
        let parent = public_parents::project(tx, mount, &mut value).await?;
        if readonly_projection(row) {
            // Lazy derived files are readonly virtual inodes, not aliases of
            // the writable object table. Retirement keeps these bounded rows
            // for exact native handles without retaining the metadata input.
            let mut snapshot = crate::native::raw_snapshot(tx, mount, value, parent).await?;
            if row.kind == "file" {
                let version =
                    incarnation::Entity::find_by_id((mount.to_owned(), row.native_incarnation))
                        .one(tx)
                        .await?
                        .ok_or(CatalogError::Schema)?;
                apply_derived_version(&mut snapshot, &version)?;
            }
            return Ok(snapshot);
        }
        (value, parent)
    } else {
        let history = native_entry::Entity::find_by_id((
            mount.to_owned(),
            sql::number(occurrence.0)?,
            sql::number(generation)?,
        ))
        .one(tx)
        .await?
        .ok_or(CatalogError::NotFound)?;
        let value: Entry = sql::decode(&history.entry)?;
        if value.occurrence_id != occurrence
            || value.native_incarnation != generation
            || value.present
        {
            return Err(CatalogError::Schema);
        }
        (value, FileId(history.parent_file_id as u64))
    };
    let mut attributes = None;
    if value.kind == EntryKind::File {
        let current = object(tx, mount, &value.canonical_item_id).await?;
        if current.native_incarnation == sql::number(generation)? {
            value.file = Some(file(&current));
            value.content_revision = Some(current.revision as u64);
        } else {
            let version =
                incarnation::Entity::find_by_id((mount.to_owned(), sql::number(generation)?))
                    .one(tx)
                    .await?
                    .ok_or(CatalogError::Schema)?;
            if version.file_id != sql::number(value.file_id.0)?
                || version.canonical_item_id != value.canonical_item_id
            {
                return Err(CatalogError::Schema);
            }
            if let Some(frozen) = &version.frozen {
                let frozen: Frozen = sql::decode(frozen)?;
                value.file = Some(frozen.file);
                value.content_revision = Some(frozen.content_revision);
                attributes = frozen.attributes;
            } else {
                // A physically created but not yet installed (or reverted)
                // target is readable, but never writable as canonical current.
                value.file = Some(ItemFile {
                    hash: version.file_hash,
                    size: version.file_size as u64,
                    media_type: version.media_type,
                });
                attributes = version
                    .initial_attributes
                    .as_deref()
                    .map(sql::decode)
                    .transpose()?;
            }
            if attributes.is_none() {
                return Err(CatalogError::Schema);
            }
        }
    }
    let mut result = crate::native::raw_snapshot(tx, mount, value, parent).await?;
    if let Some(mut attrs) = attributes {
        attrs.link_count = result.attributes.link_count;
        result.attributes = attrs;
    }
    Ok(result)
}

pub(crate) async fn validate(
    tx: &DatabaseTransaction,
    mount: &str,
    occurrence: OccurrenceId,
    generation: u64,
) -> CatalogResult<AttributeSnapshot> {
    validate_admitted(tx, mount, occurrence, generation, |_| Ok(())).await
}

pub(crate) async fn validate_admitted(
    tx: &DatabaseTransaction,
    mount: &str,
    occurrence: OccurrenceId,
    generation: u64,
    admit: impl FnOnce(&Entry) -> CatalogResult<()>,
) -> CatalogResult<AttributeSnapshot> {
    if let Some(row) = crate::derived::read::inode(tx, mount, occurrence).await? {
        let value = crate::derived::read::native_attributes(tx, mount, &row, generation).await?;
        admit(&value.entry)?;
        return Ok(value);
    }
    let value = snapshot(tx, mount, occurrence, generation).await?;
    admit(&value.entry)?;
    if let Some(row) = entry::Entity::find_by_id((mount.to_owned(), sql::number(occurrence.0)?))
        .one(tx)
        .await?
        && readonly_projection(&row)
    {
        // Retained virtual inodes do not have a writable object row.
        // Native mutation entry points separately enforce writable_native;
        // reads such as list/get xattr must still work on readonly entries.
        return Ok(value);
    }
    if value.entry.kind == EntryKind::File
        && object(tx, mount, &value.entry.canonical_item_id)
            .await?
            .native_incarnation
            != sql::number(generation)?
    {
        return Err(CatalogError::Conflict);
    }
    Ok(value)
}
