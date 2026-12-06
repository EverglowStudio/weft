use crate::{
    AttributeSnapshot, CatalogError, CatalogResult, CatalogStore, Entry, EntryKind, OccurrenceId,
    catalog, derived::read, incarnation, sql,
};
use sea_orm::DatabaseTransaction;

impl CatalogStore {
    /// Resolve and project an exact native lookup in one snapshot. Admission verifies
    /// the host identity and reports whether the session retains this directory.
    pub async fn lookup_native(
        &self,
        mount: &str,
        parent: OccurrenceId,
        native_incarnation: u64,
        name: &str,
        admit: impl Fn(&Entry) -> CatalogResult<bool>,
    ) -> CatalogResult<AttributeSnapshot> {
        if native_incarnation == 0 {
            return Err(CatalogError::StaleNative);
        }
        if let Some(snapshot) = self
            .live_lookup_native(mount, parent, native_incarnation, name, &admit)
            .await?
        {
            return Ok(snapshot);
        }
        if let Some(snapshot) = read::probe::lookup_native(
            self.read_connection()?,
            mount,
            parent,
            native_incarnation,
            name,
            &admit,
        )
        .await?
        {
            return Ok(snapshot);
        }
        let tx = self.attribute_read_snapshot().await?;
        let result = lookup_in(&tx, mount, parent, native_incarnation, name, &admit, false).await;
        if let Some(snapshot) = sql::finish(tx, result).await? {
            return Ok(snapshot);
        }
        // An unseen graph or frozen member needs a durable occurrence. Recheck the
        // request under the same lifecycle fence as publication before allocating it.
        let tx = self.begin().await?;
        let result = lookup_in(&tx, mount, parent, native_incarnation, name, &admit, true)
            .await
            .and_then(|snapshot| snapshot.ok_or(CatalogError::Schema));
        sql::finish(tx, result).await
    }
}

async fn lookup_in(
    tx: &DatabaseTransaction,
    mount: &str,
    parent: OccurrenceId,
    native_incarnation: u64,
    name: &str,
    admit: &impl Fn(&Entry) -> CatalogResult<bool>,
    realize: bool,
) -> CatalogResult<Option<AttributeSnapshot>> {
    let directory = incarnation::snapshot(tx, mount, parent, native_incarnation)
        .await?
        .entry;
    let held = admit(&directory)?;
    if directory.kind != EntryKind::Directory {
        return Err(CatalogError::NotDirectory);
    }
    let child = match name {
        "." => read::get(tx, mount, directory.occurrence_id).await?,
        ".." => read::get(tx, mount, directory.parent).await?,
        _ => {
            match read::directory_with_access(
                tx,
                mount,
                parent,
                read::DirectoryAccess::Native { held },
            )
            .await?
            {
                read::Directory::Materialized {
                    sequence,
                    children_gen,
                    children_parent,
                    ..
                } => {
                    let row =
                        read::named_child(tx, mount, children_gen, children_parent, name).await?;
                    let native = read::snapshot(row.native.entry.clone())?.native_incarnation;
                    return read::native_child_attributes(tx, mount, sequence, parent, row, native)
                        .await
                        .map(Some);
                }
                read::Directory::Current(contents) => {
                    let Some(entry) =
                        catalog::lookup_current(tx, mount, parent, contents, name, false, realize)
                            .await?
                    else {
                        return Ok(None);
                    };
                    entry
                }
            }
        }
    };
    incarnation::snapshot(tx, mount, child.occurrence_id, child.native_incarnation)
        .await
        .map(Some)
}
