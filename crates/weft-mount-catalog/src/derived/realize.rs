//! Allocate only visited members. Durable identities never encode display names.
use super::*;
use crate::{
    DerivedEntry, DerivedTarget, Entry, EntryKind, catalog,
    entities::{derived_identity, incarnation, native_mount},
};
use std::collections::HashMap;

pub(super) async fn root(
    tx: &DatabaseTransaction,
    header: &derived::Model,
    plan: &DerivedPlan,
) -> CatalogResult<GenerationRootRef> {
    let root = member(
        tx,
        &header.mount_id,
        &header.generation_id,
        OccurrenceId(header.parent as u64),
        &DerivedEntry {
            identity: plan.root.key.clone(),
            name: format!(".weft-publish-generation-{}", header.generation_id),
            target: DerivedTarget::Directory(plan.root.clone()),
        },
        true,
    )
    .await?;
    let row = generation::Model {
        mount_id: header.mount_id.clone(),
        generation_id: header.generation_id.clone(),
        boundary_id: header.boundary_id.clone(),
        root: sql::number(root.occurrence_id.0)?,
        parent: header.parent,
        name: header.name.clone(),
        nodes: 0,
    };
    generation::Entity::insert(row.clone().into_active_model())
        .exec(tx)
        .await?;
    crate::generation::root_ref(tx, row).await
}

async fn identity_id(
    tx: &DatabaseTransaction,
    mount: &str,
    encoded: String,
    first: OccurrenceId,
) -> CatalogResult<i64> {
    let hash = blake3::hash(encoded.as_bytes()).to_hex().to_string();
    if let Some(old) = derived_identity::Entity::find_by_id((mount.to_owned(), hash.clone()))
        .one(tx)
        .await?
    {
        // Hashes index exact encodings; a collision never aliases two keys.
        if old.key != encoded {
            return Err(CatalogError::Conflict);
        }
        return Ok(old.file_id);
    }
    let file_id = sql::number(first.0)?;
    derived_identity::Entity::insert(derived_identity::ActiveModel {
        mount_id: Set(mount.into()),
        key_hash: Set(hash),
        key: Set(encoded),
        file_id: Set(file_id),
    })
    .exec(tx)
    .await?;
    Ok(file_id)
}

fn encoded_identity(value: &DerivedEntry, root: bool) -> CatalogResult<String> {
    if value.identity.is_empty()
        || value.identity.len() > crate::MAX_DERIVED_KEY_BYTES
        || names::component(&value.name)? != value.name
        || (!root && names::reserved(&value.name))
    {
        return Err(CatalogError::Invalid);
    }
    encode_bounded(&value.identity, MAX_KEY_RECORD_BYTES)
}

fn identity_hash(value: &DerivedEntry) -> String {
    blake3::hash(&value.identity).to_hex().to_string()
}

fn member_nodes(
    mount: &str,
    generation_id: &str,
    parent: OccurrenceId,
) -> CatalogResult<sea_orm::Select<derived_node::Entity>> {
    Ok(derived_node::Entity::find()
        .filter(derived_node::Column::MountId.eq(mount))
        .filter(derived_node::Column::GenerationId.eq(generation_id))
        .filter(derived_node::Column::Parent.eq(sql::number(parent.0)?)))
}

fn existing_member(
    value: &DerivedEntry,
    identity: &str,
    old: &derived_node::Model,
    row: &entry::Model,
) -> CatalogResult<Entry> {
    let entry = sql::snapshot(row)?;
    let same_target = match &value.target {
        DerivedTarget::Directory(key) => {
            entry.kind == EntryKind::Directory
                && old.directory.as_deref()
                    == Some(encode_bounded(key, MAX_KEY_RECORD_BYTES)?.as_str())
        }
        DerivedTarget::File {
            canonical_item_id,
            file,
        } => {
            entry.kind == EntryKind::File
                && entry.canonical_item_id == *canonical_item_id
                && entry.file.as_ref() == Some(file)
        }
    };
    if old.identity != identity || entry.name != value.name || !same_target || !entry.present {
        return Err(CatalogError::Conflict);
    }
    Ok(entry)
}

/// Fetch materialized members of one bounded product page under its catalog transaction.
pub(super) async fn members(
    tx: &DatabaseTransaction,
    mount: &str,
    generation_id: &str,
    parent: OccurrenceId,
    values: &[DerivedEntry],
) -> CatalogResult<Vec<Entry>> {
    if values.is_empty() {
        return Ok(Vec::new());
    }
    let hashes: Vec<_> = values.iter().map(identity_hash).collect();
    let nodes = member_nodes(mount, generation_id, parent)?
        .filter(derived_node::Column::IdentityHash.is_in(hashes.iter()))
        .all(tx)
        .await?;
    let rows: HashMap<_, _> = if nodes.is_empty() {
        HashMap::new()
    } else {
        entry::Entity::find()
            .filter(entry::Column::MountId.eq(mount))
            .filter(entry::Column::OccurrenceId.is_in(nodes.iter().map(|node| node.occurrence_id)))
            .all(tx)
            .await?
            .into_iter()
            .map(|row| (row.occurrence_id, row))
            .collect()
    };
    let by_hash: HashMap<_, _> = nodes
        .iter()
        .map(|node| (node.identity_hash.as_str(), node))
        .collect();
    let mut entries = Vec::with_capacity(values.len());
    // Validate and allocate in product order to preserve the first member error.
    for (value, hash) in values.iter().zip(hashes) {
        let entry = if let Some(old) = by_hash.get(hash.as_str()) {
            let identity = encoded_identity(value, false)?;
            let id = sql::number(old.occurrence_id as u64)?;
            let row = rows.get(&id).ok_or(CatalogError::NotFound)?;
            existing_member(value, &identity, old, row)?
        } else {
            // Recheck misses: a preceding member may have allocated this hash.
            member(tx, mount, generation_id, parent, value, false).await?
        };
        entries.push(entry);
    }
    Ok(entries)
}

pub(super) async fn member(
    tx: &DatabaseTransaction,
    mount: &str,
    generation_id: &str,
    parent: OccurrenceId,
    value: &DerivedEntry,
    root: bool,
) -> CatalogResult<Entry> {
    let identity = encoded_identity(value, root)?;
    let identity_hash = identity_hash(value);
    if let Some(old) = member_nodes(mount, generation_id, parent)?
        .filter(derived_node::Column::IdentityHash.eq(&identity_hash))
        .one(tx)
        .await?
    {
        let row = sql::entry(tx, mount, OccurrenceId(old.occurrence_id as u64)).await?;
        return existing_member(value, &identity, &old, &row);
    }
    if sql::named(tx, mount, parent, &value.name).await?.is_some() {
        return Err(CatalogError::Conflict);
    }
    let chain = graph::ancestors(tx, mount, parent).await?;
    if chain.len() + 1 >= crate::MAX_DEPTH {
        return Err(CatalogError::Capacity);
    }
    let id = catalog::allocate(tx, mount).await?;
    let revision = sql::revision(tx).await?;
    let (file_id, native_incarnation, canonical, directory, file, base) = match &value.target {
        DerivedTarget::Directory(key) => {
            key.validate()?;
            (
                identity_id(
                    tx,
                    mount,
                    encode_bounded(&("directory", &key.key), MAX_KEY_RECORD_BYTES)?,
                    id,
                )
                .await?,
                sql::number(id.0)?,
                generation_id.to_owned(),
                Some(encode_bounded(key, MAX_KEY_RECORD_BYTES)?),
                None,
                None,
            )
        }
        DerivedTarget::File {
            canonical_item_id,
            file,
        } => {
            sql::uuid(canonical_item_id)?;
            sql::file(file)?;
            let file_id =
                identity_id(tx, mount, sql::encode(&("file", canonical_item_id))?, id).await?;
            let old = entry::Entity::find()
                .filter(entry::Column::MountId.eq(mount))
                .filter(entry::Column::GenerationId.eq(generation_id))
                .filter(entry::Column::CanonicalItemId.eq(canonical_item_id))
                .filter(entry::Column::Kind.eq("file"))
                .one(tx)
                .await?;
            let incarnation = if let Some(old) = old {
                if old.file_hash.as_deref() != Some(file.hash.as_str())
                    || old.file_size != Some(sql::number(file.size)?)
                    || old.media_type.as_deref() != Some(file.media_type.as_str())
                {
                    return Err(CatalogError::Conflict);
                }
                old.native_incarnation
            } else {
                sql::number(id.0)?
            };
            // A readonly retained namespace has its own inode identity. It must
            // not initialize or redirect the authoritative writable object from
            // historical bytes when that object has never been visited.
            (
                file_id,
                incarnation,
                canonical_item_id.clone(),
                None,
                Some(file.clone()),
                Some(incarnation),
            )
        }
    };
    let row = entry::Model {
        mount_id: mount.into(),
        occurrence_id: sql::number(id.0)?,
        file_id,
        native_incarnation,
        parent: sql::number(parent.0)?,
        entry_id: Some(uuid::Uuid::new_v4().to_string()),
        bound_entry_id: None,
        canonical_item_id: canonical,
        name: value.name.clone(),
        live_name: Some(value.name.clone()),
        kind: if file.is_some() { "file" } else { "directory" }.into(),
        file_hash: file.as_ref().map(|f| f.hash.clone()),
        file_size: file.as_ref().map(|f| sql::number(f.size)).transpose()?,
        media_type: file.as_ref().map(|f| f.media_type.clone()),
        link_target: None,
        revision: sql::number(revision)?,
        content_revision: file.as_ref().map(|_| sql::number(revision)).transpose()?,
        reserved: false,
        observed: false,
        generation_id: Some(generation_id.into()),
    };
    entry::Entity::insert(row.clone().into_active_model())
        .exec(tx)
        .await?;
    let result = sql::snapshot(&row)?;
    crate::native::allocated(tx, mount, &result).await?;
    if let (Some(file), Some(base)) = (file, base) {
        if incarnation::Entity::find_by_id((mount.to_owned(), native_incarnation))
            .one(tx)
            .await?
            .is_none()
        {
            let attributes = if native_mount::Entity::find_by_id(mount.to_owned())
                .one(tx)
                .await?
                .is_some()
            {
                let parent_file = sql::snapshot(&sql::entry(tx, mount, parent).await?)?.file_id;
                Some(sql::encode(
                    &crate::native::raw_snapshot(tx, mount, result.clone(), parent_file)
                        .await?
                        .attributes,
                )?)
            } else {
                None
            };
            incarnation::Entity::insert(incarnation::ActiveModel {
                mount_id: Set(mount.into()),
                native_incarnation: Set(native_incarnation),
                canonical_item_id: Set(result.canonical_item_id.clone()),
                file_id: Set(file_id),
                base_incarnation: Set(base),
                file_hash: Set(file.hash),
                file_size: Set(sql::number(file.size)?),
                media_type: Set(file.media_type),
                revision: Set(sql::number(revision)?),
                initial_attributes: Set(attributes),
                frozen: Set(None),
            })
            .exec(tx)
            .await?;
        }
    }
    derived_node::Entity::insert(derived_node::ActiveModel {
        mount_id: Set(mount.into()),
        occurrence_id: Set(sql::number(id.0)?),
        generation_id: Set(generation_id.into()),
        parent: Set(sql::number(parent.0)?),
        identity_hash: Set(identity_hash),
        identity: Set(identity),
        directory: Set(directory),
    })
    .exec(tx)
    .await?;
    Ok(result)
}
