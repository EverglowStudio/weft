//! Exact native attributes for one bounded directory page.
use crate::{
    AttributeSnapshot, CatalogError, CatalogResult, CatalogStore, MAX_PAGE, OccurrenceId,
    entities::{attributes, entry, incarnation},
    sql,
};
use sea_orm::{
    ColumnTrait, DatabaseTransaction, EntityTrait, QueryFilter, QuerySelect,
    sea_query::{Asterisk, Expr, ExprTrait},
};
use std::collections::{BTreeSet, HashMap};

impl CatalogStore {
    /// Keep the caller's occurrence order, including repeated identities. The
    /// returned data is from one deferred snapshot; no read realizes or retains an item.
    pub async fn attributes_native_page(
        &self,
        mount: &str,
        requested: &[(OccurrenceId, u64)],
    ) -> CatalogResult<Vec<AttributeSnapshot>> {
        if requested.len() > MAX_PAGE as usize {
            return Err(CatalogError::Invalid);
        }
        if requested.is_empty() {
            return Ok(Vec::new());
        }
        let tx = self.attribute_read_snapshot().await?;
        let result = snapshots(&tx, mount, requested).await;
        sql::finish(tx, result).await
    }
}

async fn occurrences(
    tx: &DatabaseTransaction,
    mount: &str,
    ids: BTreeSet<i64>,
) -> CatalogResult<HashMap<i64, entry::Model>> {
    Ok(entry::Entity::find()
        .filter(entry::Column::MountId.eq(mount))
        .filter(entry::Column::OccurrenceId.is_in(ids))
        .all(tx)
        .await?
        .into_iter()
        .map(|row| (row.occurrence_id, row))
        .collect())
}

async fn snapshots(
    tx: &DatabaseTransaction,
    mount: &str,
    requested: &[(OccurrenceId, u64)],
) -> CatalogResult<Vec<AttributeSnapshot>> {
    sql::uuid(mount)?;
    let materialized = crate::derived::read::native_page(tx, mount, requested).await?;
    let remaining: Vec<_> = requested
        .iter()
        .filter(|(id, _)| !materialized.contains_key(id))
        .filter_map(|(id, _)| i64::try_from(id.0).ok())
        .collect();
    let anchors = crate::derived::read::public_snapshots(tx, mount, &remaining).await?;
    if !materialized.is_empty() || !anchors.is_empty() {
        let owner = super::config(tx, mount).await?;
        let mut results = Vec::with_capacity(requested.len());
        for &(id, native) in requested {
            let snapshot = match materialized.get(&id) {
                Some(row) => crate::derived::read::page_attributes(row, &owner, native)?,
                None => match anchors.get(&id) {
                    Some(anchor) => crate::derived::read::exact_anchor(anchor, native)?,
                    None => crate::incarnation::snapshot(tx, mount, id, native).await?,
                },
            };
            results.push(snapshot);
        }
        return Ok(results);
    }
    let current = occurrences(
        tx,
        mount,
        requested
            .iter()
            .filter_map(|(id, _)| i64::try_from(id.0).ok())
            .collect(),
    )
    .await?;
    let projections = requested.iter().map(|&(id, generation)| {
        let row = current.get(&i64::try_from(id.0).ok()?)?;
        (!row.reserved
            && generation >= 2
            && Some(row.native_incarnation) == i64::try_from(generation).ok()
            && crate::incarnation::readonly_projection(row))
        .then_some(row)
    });
    let Some(rows) = projections.collect::<Option<Vec<_>>>() else {
        // Bound aliases can point at writable objects or frozen bytes, while
        // retired identities can live only in native_entry. Let the exact
        // reader resolve those cases (and errors) in request order, reusing
        // this transaction's occurrence rows and misses.
        let mut result = Vec::with_capacity(requested.len());
        for &(id, generation) in requested {
            let row = i64::try_from(id.0).ok().and_then(|id| current.get(&id));
            result
                .push(crate::incarnation::snapshot_from_row(tx, mount, id, generation, row).await?);
        }
        return Ok(result);
    };

    let parents = crate::incarnation::public_parents::batch(
        tx,
        mount,
        rows.iter().map(|row| row.parent).collect(),
    )
    .await?;
    let owner = super::config(tx, mount).await;
    let file_ids: BTreeSet<_> = rows.iter().map(|row| row.file_id).collect();
    let attrs: HashMap<_, _> = attributes::Entity::find()
        .filter(attributes::Column::MountId.eq(mount))
        .filter(attributes::Column::FileId.is_in(file_ids))
        .all(tx)
        .await?
        .into_iter()
        .map(|row| (row.file_id, row))
        .collect();
    let pairs: BTreeSet<_> = rows
        .iter()
        .map(|row| (row.file_id, row.native_incarnation))
        .collect();
    let links: HashMap<_, _> = entry::Entity::find()
        .select_only()
        .columns([entry::Column::FileId, entry::Column::NativeIncarnation])
        .column_as(Expr::col(Asterisk).count(), "links")
        .filter(entry::Column::MountId.eq(mount))
        .filter(
            Expr::tuple([
                entry::Column::FileId.into_expr(),
                entry::Column::NativeIncarnation.into_expr(),
            ])
            .in_tuples(pairs),
        )
        .filter(entry::Column::Reserved.eq(false))
        .filter(entry::Column::LiveName.is_not_null())
        .group_by(entry::Column::FileId)
        .group_by(entry::Column::NativeIncarnation)
        .into_tuple::<(i64, i64, i64)>()
        .all(tx)
        .await?
        .into_iter()
        .map(|(file, generation, count)| ((file, generation), count as u64))
        .collect();
    let revision = super::snapshot_revision(tx).await;
    let generations: BTreeSet<_> = rows
        .iter()
        .filter(|row| row.kind == "file")
        .map(|row| row.native_incarnation)
        .collect();
    let versions: HashMap<_, _> = if generations.is_empty() {
        HashMap::new()
    } else {
        incarnation::Entity::find()
            .filter(incarnation::Column::MountId.eq(mount))
            .filter(incarnation::Column::NativeIncarnation.is_in(generations))
            .all(tx)
            .await?
            .into_iter()
            .map(|row| (row.native_incarnation, row))
            .collect()
    };

    rows.into_iter()
        .map(|row| {
            let mut value = sql::snapshot(row)?;
            let parent = parents.project(&mut value)?;
            let owner = owner.as_ref().map_err(Clone::clone)?;
            let attr = super::attribute_row(owner, &value, attrs.get(&row.file_id).cloned())?;
            let links = links
                .get(&(row.file_id, row.native_incarnation))
                .copied()
                .unwrap_or(0);
            let mut result = super::assemble(value, parent, owner, attr, links, revision.clone()?);
            if row.kind == "file" {
                let version = versions
                    .get(&row.native_incarnation)
                    .ok_or(CatalogError::Schema)?;
                crate::incarnation::apply_derived_version(&mut result, version)?;
            }
            Ok(result)
        })
        .collect()
}
