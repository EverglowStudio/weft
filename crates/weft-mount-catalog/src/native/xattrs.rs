use super::*;
use crate::derived::read::probe::{self, XattrRead, XattrValue};
use crate::{MAX_XATTR_BYTES, MAX_XATTR_NAME_BYTES, SetXattr, XattrPolicy, entities::xattr};
use sea_orm::{QueryOrder, QuerySelect};

fn name(value: &str) -> CatalogResult<()> {
    if value.is_empty() || value.contains('\0') {
        return Err(CatalogError::Invalid);
    }
    if value.len() > MAX_XATTR_NAME_BYTES {
        return Err(CatalogError::NameTooLong);
    }
    Ok(())
}

impl CatalogStore {
    pub async fn get_xattr(
        &self,
        mount: &str,
        occurrence: OccurrenceId,
        key: &str,
    ) -> CatalogResult<Vec<u8>> {
        name(key)?;
        let tx = self.attribute_read_snapshot().await?;
        let result = async {
            let value = fixed_entry(&tx, mount, occurrence).await?;
            config(&tx, mount).await?;
            let row = xattr::Entity::find_by_id((
                mount.to_owned(),
                sql::number(value.file_id.0)?,
                key.to_owned(),
            ))
            .one(&tx)
            .await?
            .ok_or(CatalogError::NoAttribute)?;
            if row.value.len() > MAX_XATTR_BYTES {
                return Err(CatalogError::Schema);
            }
            Ok(row.value)
        }
        .await;
        sql::finish(tx, result).await
    }

    /// One complete bounded list. Empty values remain listed; exact key bytes
    /// are preserved and the final NUL-separated list is at most 32 KiB.
    pub async fn list_xattrs(
        &self,
        mount: &str,
        occurrence: OccurrenceId,
    ) -> CatalogResult<Vec<String>> {
        let tx = self.attribute_read_snapshot().await?;
        let result = async {
            let value = fixed_entry(&tx, mount, occurrence).await?;
            config(&tx, mount).await?;
            let names = xattr::Entity::find()
                .select_only()
                .column(xattr::Column::Name)
                .filter(xattr::Column::MountId.eq(mount))
                .filter(xattr::Column::FileId.eq(sql::number(value.file_id.0)?))
                .order_by_asc(xattr::Column::Name)
                .limit(MAX_XATTR_NAMES as u64 + 1)
                .into_tuple::<String>()
                .all(&tx)
                .await?;
            if names.len() > MAX_XATTR_NAMES || names.iter().any(|key| name(key).is_err()) {
                return Err(CatalogError::Schema);
            }
            Ok(names)
        }
        .await;
        sql::finish(tx, result).await
    }

    pub async fn get_xattr_native(
        &self,
        mount: &str,
        occurrence: OccurrenceId,
        native_incarnation: u64,
        key: &str,
    ) -> CatalogResult<Vec<u8>> {
        name(key)?;
        self.get_xattr_native_admitted(mount, occurrence, native_incarnation, key, |_| Ok(()))
            .await
    }

    pub async fn get_xattr_native_admitted(
        &self,
        mount: &str,
        occurrence: OccurrenceId,
        native_incarnation: u64,
        key: &str,
        admit: impl FnOnce(&Entry) -> CatalogResult<()>,
    ) -> CatalogResult<Vec<u8>> {
        if occurrence.0 >= crate::derived::live::FIRST_DIRECTORY_ALIAS as u64
            && let Some(snapshot) = self
                .live_attributes(mount, occurrence, Some(native_incarnation))
                .await?
        {
            admit(&snapshot.entry)?;
            name(key)?;
            return Err(CatalogError::NoAttribute);
        }
        let probe_key = name(key).ok().map(|()| key);
        if let Some((entry, XattrValue::Value(value))) = probe::xattr(
            self.read_connection()?,
            mount,
            occurrence,
            native_incarnation,
            XattrRead::Get(probe_key),
        )
        .await?
        {
            admit(&entry)?;
            name(key)?;
            let value = value.ok_or(CatalogError::NoAttribute)?;
            if value.len() > MAX_XATTR_BYTES {
                return Err(CatalogError::Schema);
            }
            return Ok(value);
        }
        let tx = self.attribute_read_snapshot().await?;
        let result = async {
            let value = crate::incarnation::validate_admitted(
                &tx,
                mount,
                occurrence,
                native_incarnation,
                |entry| {
                    admit(entry)?;
                    name(key)
                },
            )
            .await?
            .entry;
            let row = xattr::Entity::find_by_id((
                mount.to_owned(),
                sql::number(value.file_id.0)?,
                key.to_owned(),
            ))
            .one(&tx)
            .await?
            .ok_or(CatalogError::NoAttribute)?;
            if row.value.len() > MAX_XATTR_BYTES {
                return Err(CatalogError::Schema);
            }
            Ok(row.value)
        }
        .await;
        sql::finish(tx, result).await
    }

    /// One complete bounded list. Empty values remain listed; exact key bytes
    /// are preserved and the final NUL-separated list is at most 32 KiB.
    pub async fn list_xattrs_native(
        &self,
        mount: &str,
        occurrence: OccurrenceId,
        native_incarnation: u64,
    ) -> CatalogResult<Vec<String>> {
        self.list_xattrs_native_admitted(mount, occurrence, native_incarnation, |_| Ok(()))
            .await
    }

    pub async fn list_xattrs_native_admitted(
        &self,
        mount: &str,
        occurrence: OccurrenceId,
        native_incarnation: u64,
        admit: impl FnOnce(&Entry) -> CatalogResult<()>,
    ) -> CatalogResult<Vec<String>> {
        if occurrence.0 >= crate::derived::live::FIRST_DIRECTORY_ALIAS as u64
            && let Some(snapshot) = self
                .live_attributes(mount, occurrence, Some(native_incarnation))
                .await?
        {
            admit(&snapshot.entry)?;
            return Ok(Vec::new());
        }
        if let Some((entry, XattrValue::Empty)) = probe::xattr(
            self.read_connection()?,
            mount,
            occurrence,
            native_incarnation,
            XattrRead::List,
        )
        .await?
        {
            admit(&entry)?;
            return Ok(Vec::new());
        }
        let tx = self.attribute_read_snapshot().await?;
        let result = async {
            let value = crate::incarnation::validate_admitted(
                &tx,
                mount,
                occurrence,
                native_incarnation,
                admit,
            )
            .await?
            .entry;
            let names = xattr::Entity::find()
                .select_only()
                .column(xattr::Column::Name)
                .filter(xattr::Column::MountId.eq(mount))
                .filter(xattr::Column::FileId.eq(sql::number(value.file_id.0)?))
                .order_by_asc(xattr::Column::Name)
                .limit(MAX_XATTR_NAMES as u64 + 1)
                .into_tuple::<String>()
                .all(&tx)
                .await?;
            if names.len() > MAX_XATTR_NAMES || names.iter().any(|key| name(key).is_err()) {
                return Err(CatalogError::Schema);
            }
            Ok(names)
        }
        .await;
        sql::finish(tx, result).await
    }

    pub async fn set_xattr(&self, request: &SetXattr) -> CatalogResult<AttributeSnapshot> {
        sql::uuid(&request.operation_id)?;
        sql::uuid(&request.mount_id)?;
        name(&request.name)?;
        if request.value.len() > MAX_XATTR_BYTES {
            return Err(CatalogError::AttributeTooLarge);
        }
        if request.policy == XattrPolicy::Delete && !request.value.is_empty() {
            return Err(CatalogError::Invalid);
        }
        let scope = sql::encode(&("mount", &request.mount_id))?;
        // Keep the existing bounded receipt encoding. A 64 KiB binary value
        // is stored once as a BLOB, never expanded into an unbounded JSON log.
        let payload = sql::encode(&(
            "xattr",
            &request.mount_id,
            request.occurrence_id,
            request.native_incarnation,
            &request.name,
            request.policy,
            request.value.len(),
            blake3::hash(&request.value).to_hex().as_str(),
        ))?;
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
            let mut attrs = load(&tx, &owner, &value).await?;
            let key = (
                request.mount_id.clone(),
                sql::number(value.file_id.0)?,
                request.name.clone(),
            );
            let old = xattr::Entity::find_by_id(key.clone()).one(&tx).await?;
            match (request.policy, old.is_some()) {
                (XattrPolicy::Create, true) => return Err(CatalogError::AlreadyExists),
                (XattrPolicy::Replace | XattrPolicy::Delete, false) => {
                    return Err(CatalogError::NoAttribute);
                }
                _ => {}
            }
            let old_bytes = old
                .as_ref()
                .map_or(0, |row| row.name.len() + 1 + row.value.len());
            let adding = request.policy != XattrPolicy::Delete;
            let new_bytes = if adding {
                request.name.len() + 1 + request.value.len()
            } else {
                0
            };
            let bytes = attrs
                .xattr_bytes
                .checked_sub(old_bytes as i64)
                .and_then(|n| n.checked_add(new_bytes as i64))
                .ok_or(CatalogError::Schema)?;
            let count = attrs.xattr_count - i32::from(old.is_some()) + i32::from(adding);
            if bytes < 0 || count < 0 {
                return Err(CatalogError::Schema);
            }
            if bytes > MAX_XATTR_TOTAL_BYTES as i64 || count > MAX_XATTR_NAMES as i32 {
                return Err(CatalogError::Capacity);
            }
            if adding {
                xattr::Entity::insert(xattr::ActiveModel {
                    mount_id: Set(request.mount_id.clone()),
                    file_id: Set(sql::number(value.file_id.0)?),
                    name: Set(request.name.clone()),
                    value: Set(request.value.clone()),
                })
                .on_conflict(
                    OnConflict::columns([
                        xattr::Column::MountId,
                        xattr::Column::FileId,
                        xattr::Column::Name,
                    ])
                    .update_column(xattr::Column::Value)
                    .to_owned(),
                )
                .exec(&tx)
                .await?;
            } else {
                xattr::Entity::delete_by_id(key).exec(&tx).await?;
            }
            attrs.xattr_count = count;
            attrs.xattr_bytes = bytes;
            attrs.change_time_ns = now_ns()?;
            save(&tx, attrs).await?;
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
}
