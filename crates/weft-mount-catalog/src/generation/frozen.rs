//! Path identities for explicit frozen inputs, which may be selected more than
//! once. The input rows remain immutable. Only an actually delivered member
//! needs a native identity below this particular publication.
use super::*;
use sea_orm::{DbBackend, Statement};

pub(crate) const DIRECTORY: &str = "frozen_public_directory";
pub(crate) const FILE: &str = "frozen_public_file";

pub(crate) fn scoped(row: &entry::Model) -> bool {
    matches!(row.kind.as_str(), DIRECTORY | FILE)
}

// Walk only immutable physical parents, never a name or the current selector.
// The same chain still exists after detach, independent of any later publication.
pub(super) async fn root(
    db: &impl ConnectionTrait,
    mount: &str,
    member: &entry::Model,
) -> CatalogResult<entry::Model> {
    let mut parent = member.parent;
    for _ in 0..crate::MAX_DEPTH {
        let row = sql::entry(db, mount, OccurrenceId(parent as u64)).await?;
        if row.reserved || row.generation_id != member.generation_id {
            break;
        }
        match row.kind.as_str() {
            super::DIRECTORY => return Ok(row),
            DIRECTORY if row.parent != parent => parent = row.parent,
            _ => break,
        }
    }
    Err(CatalogError::Schema)
}

pub(super) async fn contents(
    db: &impl ConnectionTrait,
    mount: &str,
    member: &entry::Model,
    activation: Option<&str>,
) -> CatalogResult<OccurrenceId> {
    let root = root(db, mount, member).await?;
    let exact = root.occurrence_id.to_string();
    if match activation {
        Some(token) => token != exact,
        None => root.bound_entry_id.is_none() || root.live_name.is_none(),
    } {
        return Err(CatalogError::StaleDirectory);
    }
    // Frozen member UUIDs are unique in the entire input (validated at
    // prepare_generation). Neither the display name nor a later public
    // activation establishes the identity of this backing directory.
    let original = entry::Entity::find()
        .filter(entry::Column::MountId.eq(mount))
        .filter(entry::Column::CanonicalItemId.eq(&member.canonical_item_id))
        .filter(entry::Column::Kind.eq("directory"))
        .filter(
            entry::Column::GenerationId.eq(member
                .generation_id
                .as_deref()
                .ok_or(CatalogError::Schema)?),
        )
        .one(db)
        .await?
        .ok_or(CatalogError::Schema)?;
    if original.bound_entry_id.is_none()
        || original.entry_id != member.entry_id
        || original.reserved
    {
        return Err(CatalogError::Schema);
    }
    Ok(OccurrenceId(original.occurrence_id as u64))
}

pub(crate) struct Scope {
    parent: OccurrenceId,
    generation: String,
    linked: bool,
}

impl Scope {
    /// Called only for Current (non-derived) contents. Ordinary directories
    /// and the private frozen input use their own original identities.
    pub(crate) async fn for_parent(
        tx: &DatabaseTransaction,
        mount: &str,
        storage: OccurrenceId,
        public: OccurrenceId,
    ) -> CatalogResult<Option<Self>> {
        if storage == public {
            return Ok(None);
        }
        let parent = sql::entry(tx, mount, public).await?;
        if !matches!(parent.kind.as_str(), super::DIRECTORY | DIRECTORY) || parent.reserved {
            return Err(CatalogError::Schema);
        }
        Ok(Some(Self {
            parent: public,
            linked: parent.live_name.is_some() && parent.bound_entry_id.is_some(),
            generation: parent.generation_id.ok_or(CatalogError::Schema)?,
        }))
    }

    pub(crate) async fn member(
        &self,
        tx: &DatabaseTransaction,
        mount: &str,
        source: &entry::Model,
        realize: bool,
    ) -> CatalogResult<Option<Entry>> {
        let edge = source
            .bound_entry_id
            .as_deref()
            .ok_or(CatalogError::Schema)?;
        let kind = match source.kind.as_str() {
            "directory" => DIRECTORY,
            "file" => FILE,
            _ => return Err(CatalogError::Schema),
        };
        if source.generation_id.as_ref() != Some(&self.generation)
            || edge != source.canonical_item_id
            || source.entry_id.as_deref() != Some(edge)
            || source.live_name.is_none()
            || source.reserved
        {
            return Err(CatalogError::Schema);
        }
        if let Some(saved) = sql::occurrence(tx, mount, self.parent, edge).await? {
            if saved.kind != kind
                || saved.generation_id != source.generation_id
                || saved.canonical_item_id != source.canonical_item_id
                || saved.reserved
                || saved.live_name.is_some() != self.linked
            {
                return Err(CatalogError::Schema);
            }
            return sql::snapshot(&saved).map(Some);
        }
        if !realize {
            return Ok(None);
        }
        let id = sql::number(catalog::allocate(tx, mount).await?.0)?;
        let mut row = source.clone();
        row.occurrence_id = id;
        row.parent = sql::number(self.parent.0)?;
        // Preserve the logical file ID of immutable bytes. Every native object
        // has a distinct incarnation; directories also have distinct st_ino,
        // so neither the kernel nor an FSItem cache can collapse their parents.
        if kind == DIRECTORY {
            row.file_id = id;
        }
        row.native_incarnation = id;
        row.kind = kind.into();
        row.observed = false;
        if !self.linked {
            row.live_name = None;
        }
        entry::Entity::insert(row.clone().into_active_model())
            .exec(tx)
            .await?;
        let value = sql::snapshot(&row)?;
        if kind == DIRECTORY {
            crate::native::allocated(tx, mount, &value).await?;
        }
        Ok(Some(value))
    }
}

/// Drop only realized frozen namespace links of the old activation. Members
/// first read later through an admitted FD get the same tombstone treatment.
/// The bounded mount's occurrence IDs are never recycled, including on reopen.
pub(crate) async fn detach(
    tx: &DatabaseTransaction,
    mount: &str,
    root: OccurrenceId,
) -> CatalogResult<()> {
    tx.execute_raw(Statement::from_sql_and_values(
        DbBackend::Sqlite,
        "WITH RECURSIVE members(id) AS (
             SELECT occurrence_id FROM weft_mount_entry
              WHERE mount_id=?1 AND parent=?2 AND kind IN (?3,?4) AND live_name IS NOT NULL
             UNION ALL
             SELECT e.occurrence_id FROM members m JOIN weft_mount_entry e
               ON e.mount_id=?1 AND e.parent=m.id AND e.kind IN (?3,?4) AND e.live_name IS NOT NULL
         ) UPDATE weft_mount_entry SET live_name=NULL
           WHERE mount_id=?1 AND occurrence_id IN (SELECT id FROM members)",
        [
            mount.into(),
            sql::number(root.0)?.into(),
            DIRECTORY.into(),
            FILE.into(),
        ],
    ))
    .await?;
    Ok(())
}
