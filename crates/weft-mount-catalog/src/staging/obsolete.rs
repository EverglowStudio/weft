//! Content-only candidates are held until every ordinary callback precondition
//! has passed. No caller may classify a generic Conflict after the transaction.
use super::*;
use crate::{CallbackObsoleteReason, EntryKind, incarnation};

pub(super) fn eligible(state: &State, value: &PublicationIntent) -> bool {
    matches!(&value.change, PublicationChange::Put { desired, .. }
        if desired.kind == EntryKind::File && state.temporary.kind == EntryKind::File)
        && state.old_temporary.is_none()
        && !content::staged(state)
}

pub(super) async fn entry(
    tx: &DatabaseTransaction,
    mount: &str,
    expected: &Entry,
    current: &Entry,
) -> CatalogResult<Option<CallbackObsoleteReason>> {
    let mut unchanged = current.clone();
    unchanged.file.clone_from(&expected.file);
    unchanged.content_revision = expected.content_revision;
    unchanged.revision = expected.revision;
    if unchanged != *expected {
        return Err(CatalogError::Conflict);
    }
    // A retained older generation, or a row inconsistent with its canonical
    // object, is an identity conflict even if its bytes happen to match.
    let object = incarnation::object(tx, mount, &current.canonical_item_id).await?;
    if object.file_id != sql::number(current.file_id.0)?
        || object.native_incarnation != sql::number(current.native_incarnation)?
        || current.file.as_ref() != Some(&incarnation::file(&object))
        || current.content_revision != Some(object.revision as u64)
    {
        return Err(CatalogError::Conflict);
    }
    if current == expected {
        return Ok(None);
    }
    // `weft-writeback` publishes the shared file/content revision and this occurrence's
    // revision in the same transaction. A revision-only or later namespace
    // change is not that fact. Native attrs do not change Entry and are not a
    // new precondition here; the global metadata revision is never consulted.
    let before = expected.content_revision.ok_or(CatalogError::Conflict)?;
    let after = current.content_revision.ok_or(CatalogError::Conflict)?;
    if after <= before || after <= expected.revision || current.revision != after {
        return Err(CatalogError::Conflict);
    }
    Ok(Some(CallbackObsoleteReason::SameIncarnationContentChanged))
}

pub(super) async fn graph(
    tx: &DatabaseTransaction,
    value: &PublicationIntent,
) -> CatalogResult<Option<CallbackObsoleteReason>> {
    let PublicationChange::Put { desired, .. } = &value.change else {
        return Err(CatalogError::Conflict);
    };
    let mount = scope_current(tx, value).await?;
    let current = desired_current(tx, &mount, desired).await?;
    let mut unchanged = current.clone();
    unchanged.file.clone_from(&desired.file);
    if unchanged != *desired {
        return Err(CatalogError::Conflict);
    }
    Ok((current.file != desired.file).then_some(CallbackObsoleteReason::DesiredFileChanged))
}

pub(super) fn reject(reason: Option<CallbackObsoleteReason>) -> CatalogResult<()> {
    match reason {
        Some(reason) => Err(CatalogError::ObsoleteRejected { reason }),
        None => Ok(()),
    }
}
